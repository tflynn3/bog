package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
)

func (g *generation) validate(ctx context.Context, m manifest, buf []byte, options validationOptions) error {
	var localBits []byte
	var source bytes.Reader
	var total uint64
	builder := segmentIndexBuilder{
		dir: g.dir, nextOrdinal: m.NextOrdinal, events: options.events, projector: g.projector, cache: options.eventCache, budget: options.budget,
		eventDir: options.eventDir, requests: options.search, archiveIndexes: options.archiveIndexes, indexFallback: options.indexFallback,
	}
	// Divide the summary allowance across the segments. Each admitted
	// generation owns up to 4 MiB of short and 8 MiB of 22-byte bitmaps.
	var searchBudget int
	if options.search && len(g.segments) != 0 {
		searchBudget = generationSearchBitmapLimit / len(g.segments)
	}
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		s, meta := &g.segments[i], m.Segments[i]
		if s.remote != nil {
			total += uint64(s.archiveRows)
			continue
		}
		b := buf[:int(meta.Size)]
		if err := builder.prepareGenerationSegment(ctx, s, meta, b, searchBudget); err != nil {
			return err
		}
		// The sidecar owns its encoded data by now. Drop references to
		// projected strings before the remaining validation passes.
		builder.reset()
		count := s.block.Info.Rows
		total += uint64(count)
		if !s.dense && s.last-s.first == uint64(count-1) {
			size := (count + 7) / 8
			if cap(localBits) < size {
				localBits = make([]byte, size)
			}
			bits := localBits[:size]
			clear(bits)
			source.Reset(b)
			if err := s.markOrdinals(ctx, &source, &builder.scratch, bits, s.first, s.last+1); err != nil {
				return err
			}
			s.dense = true
		}
		if s.archiveRows != 0 && !s.dense {
			return corrupt(s.name, "incomplete archive ordinal coverage")
		}
		if options.search && !s.cold && count > 1 {
			if err := s.indexWatchOrdinals(ctx, g.dir, b, &builder.scratch); err != nil {
				return err
			}
		}
		if s.cold {
			s.block = s.block.WithoutDictionary()
		}
	}
	if total != m.NextOrdinal {
		return fmt.Errorf("%w: checkpoint row count differs from manifest", ErrIntegrity)
	}
	// Keep only the block decoder for sparse ordinal validation.
	builder.postings = nil
	builder.projections = nil
	builder.codec = projectionCodec{}
	segments := g.segments
	if m.Version == 3 {
		segments, total = segments[:m.LegacySegments], m.LegacyRows
	}
	return g.validateOrdinals(ctx, segments, buf, total, &builder.scratch)
}

func (s *segment) openVerifiedBlock(dir *os.File, meta checkpoint.Segment, b []byte) error {
	if err := s.readVerified(dir, b); err != nil {
		return err
	}
	block, err := checkpoint.OpenBlock(b)
	if err != nil {
		return segmentError(s.name, err)
	}
	if err := meta.CheckBlock(block.Info); err != nil {
		return segmentError(s.name, err)
	}
	s.block = block
	return nil
}

func (b *segmentIndexBuilder) index(ctx context.Context, s *segment, data []byte, buildEvents bool, searchBudget int, rawIndex []byte) (err error) {
	block := &s.block
	count := block.Info.Rows
	points := maxSeekPoints
	if s.cold {
		points = 8
		searchBudget = 0
	}
	step := (count + points - 1) / points
	s.points = make([]seekPoint, 0, (count+step-1)/step)
	s.first = b.nextOrdinal
	search := newSearchRangeBuilder(block.Info, searchBudget)
	var pages rawPageBuilder
	if block.ArchivePacked() && search.target != 0 {
		pages.left = rawPageBudgetFactor * searchBudget
		defer func() {
			if pages.encoder != nil {
				err = errors.Join(err, pages.encoder.Close())
			}
		}()
	}
	s.requests.covered = b.requests
	b.reset()
	var prev Position
	orderedOrdinals := true
	var watch watchRangeBuilder
	if b.appendOrdinals != nil && b.requests && !s.cold && count > 1 {
		watch = newWatchRangeBuilder(block.Info)
	}
	i := 0
	err = block.Walk(ctx, data, &b.scratch, func(pos checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) error {
		key := Position{row.Time, row.Ordinal}
		if key.Ordinal >= b.nextOrdinal || (i != 0 && !prev.less(key)) ||
			s.archiveRows != 0 && (key.Ordinal < s.archiveFirst || key.Ordinal-s.archiveFirst >= uint64(s.archiveRows)) {
			return corrupt(s.name, "invalid row order or ordinal")
		}
		if b.appendOrdinals != nil {
			if key.Ordinal < b.appendBase {
				return corrupt(s.name, "new segment overlaps predecessor ordinals")
			}
			if !markOrdinal(b.appendOrdinals, key.Ordinal-b.appendBase) {
				return corrupt(s.name, "duplicate append ordinal")
			}
			if watch.ranges != nil {
				watch.add(pos, row)
			}
		}
		orderedOrdinals = orderedOrdinals && (i == 0 || prev.Ordinal < key.Ordinal)
		s.maxLineBytes = max(s.maxLineBytes, row.LineBytes)
		if i%step == 0 {
			s.points = append(s.points, seekPoint{key: key, position: pos})
		}
		search.add(key, pos, line)
		if err := pages.add(len(search.ranges)-1, key, line); err != nil {
			return err
		}
		if rawIndex != nil {
			addArchiveGrams(rawIndex[rawIndexHeader:len(rawIndex)-sha256.Size], line)
		}
		s.requests.add(pos, row, line)
		if buildEvents {
			if err := ctx.Err(); err != nil {
				return err
			}
			b.addEvent(pos, row, line)
			if i+1 == projectionCapacitySample {
				b.reserveProjectionCapacity(count)
			}
		}
		s.first = min(s.first, key.Ordinal)
		s.last = max(s.last, key.Ordinal)
		prev = key
		i++
		return nil
	})
	if err != nil {
		return segmentError(s.name, err)
	}
	s.lo, s.hi = block.Info.MinTime, block.Info.MaxTime
	s.search = search.ranges
	if err := pages.finish(s.search, rawPageBudgetFactor*searchBudget); err != nil {
		return segmentError(s.name, err)
	}
	s.requests.finish()
	s.watch = watch.ranges
	// For other loads only increasing runs prove local uniqueness here.
	s.dense = (orderedOrdinals || b.appendOrdinals != nil) && s.last-s.first == uint64(count-1)
	return nil
}

const projectionCapacitySample = 512

// Estimate capacity from the first 512 rows. Segments with a substantial
// mapped fraction can otherwise allocate and copy several posting and
// projection arrays before the sidecar is written. Cap the estimate for
// larger legacy blocks and keep incremental growth below 12.5% mapped.
func (b *segmentIndexBuilder) reserveProjectionCapacity(rows int) {
	if len(b.projections) < projectionCapacitySample/8 {
		return
	}
	const maxEstimatedRows = 16 << 10
	rows = min(rows, maxEstimatedRows)
	if n := len(b.projections) * rows / projectionCapacitySample; n > cap(b.projections) {
		projections := make([]projectedRow, len(b.projections), n)
		copy(projections, b.projections)
		b.projections = projections
	}
	if n := len(b.postings) * rows / projectionCapacitySample; n > cap(b.postings) {
		postings := make([]ingest.Posting, len(b.postings), n)
		copy(postings, b.postings)
		b.postings = postings
	}
}

func (s *segment) markOrdinals(ctx context.Context, source io.ReaderAt, scratch *checkpoint.BlockScratch, bits []byte, lo, hi uint64) error {
	cur := s.block.Cursor(source, s.block.Start())
	for i := 0; i < s.block.Info.Rows; i++ {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		row, err := cur.Next(scratch)
		if err != nil {
			return segmentError(s.name, err)
		}
		ord := row.Ordinal
		if lo <= ord && ord < hi && !markOrdinal(bits, ord-lo) {
			return corrupt(s.name, "duplicate append ordinal")
		}
	}
	return nil
}

func markOrdinal(bits []byte, ordinal uint64) bool {
	i, mask := ordinal/8, byte(1<<(ordinal%8))
	if bits[i]&mask != 0 {
		return false
	}
	bits[i] |= mask
	return true
}

const ordinalsPerPage = 1 << 24 // 2 MiB bitmap, independent of history length.

func (g *generation) validateOrdinals(ctx context.Context, segments []segment, buf []byte, total uint64, scratch *checkpoint.BlockScratch) error {
	byOrdinal := make([]*segment, len(segments))
	for i := range segments {
		byOrdinal[i] = &segments[i]
	}
	sort.Slice(byOrdinal, func(i, j int) bool { return byOrdinal[i].first < byOrdinal[j].first })
	var next uint64
	for _, s := range byOrdinal {
		if !s.dense || s.first != next {
			return g.validateOrdinalPages(ctx, buf, total, byOrdinal, scratch)
		}
		next = s.last + 1
	}
	return nil
}

// v1 also permits runs with noncontiguous append ordinals. Validate these
// exactly using bounded ordinal windows and reread only sparse runs intersecting
// each window. Since the overall count is known, uniqueness implies coverage.
func (g *generation) validateOrdinalPages(ctx context.Context, buf []byte, total uint64, ordered []*segment, scratch *checkpoint.BlockScratch) error {
	bits := make([]byte, (min(total, ordinalsPerPage)+7)/8)
	for lo := uint64(0); lo < total; lo += ordinalsPerPage {
		clear(bits)
		hi := min(total, lo+ordinalsPerPage)
		for _, s := range ordered {
			if err := ctx.Err(); err != nil {
				return err
			}
			if s.first >= hi {
				break
			}
			if s.last < lo {
				continue
			}
			if s.dense {
				for ord := max(lo, s.first); ord < min(hi, s.last+1); ord++ {
					if !markOrdinal(bits, ord-lo) {
						return corrupt(s.name, "duplicate append ordinal")
					}
				}
				continue
			}
			b := buf[:int(s.stat.Size())]
			if err := s.readVerified(g.dir, b); err != nil {
				return err
			}
			if err := s.markOrdinals(ctx, bytes.NewReader(b), scratch, bits, lo, hi); err != nil {
				return err
			}
		}
	}
	return nil
}
