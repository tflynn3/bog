package history

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"sort"

	"bog/internal/checkpoint"
)

func (g *generation) validate(ctx context.Context, m manifest, buf []byte, options validationOptions) error {
	var localBits []byte
	var source bytes.Reader
	var total uint64
	builder := segmentIndexBuilder{
		dir: g.dir, nextOrdinal: m.NextOrdinal, events: options.events, projector: g.projector, cache: options.eventCache,
	}
	// Each admitted generation keeps at most 4 MiB of filter bits. Divide
	// the allowance among its segments, keeping retired generations independent.
	var searchBudget int
	if options.search && len(g.segments) != 0 {
		searchBudget = generationSearchBitmapLimit / len(g.segments)
	}
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		s, meta := &g.segments[i], m.Segments[i]
		b := buf[:int(meta.Size)]
		if err := builder.prepare(ctx, s, meta, b, true, searchBudget); err != nil {
			return err
		}
		count := s.block.Info.Rows
		total += uint64(count)
		if s.last-s.first+1 == uint64(count) {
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
	}
	if total != m.NextOrdinal {
		return fmt.Errorf("%w: checkpoint row count differs from manifest", ErrIntegrity)
	}
	return g.validateOrdinals(ctx, buf, total, &builder.scratch)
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

func (b *segmentIndexBuilder) index(ctx context.Context, s *segment, data []byte, buildEvents bool, searchBudget int) error {
	block := &s.block
	count := block.Info.Rows
	step := (count + maxSeekPoints - 1) / maxSeekPoints
	s.points = make([]seekPoint, 0, (count+step-1)/step)
	s.first = b.nextOrdinal
	search := newSearchRangeBuilder(block.Info, searchBudget)
	b.postings = b.postings[:0]
	var prev Position
	i := 0
	err := block.Walk(ctx, data, &b.scratch, func(pos checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) error {
		key := Position{row.Time, row.Ordinal}
		if key.Ordinal >= b.nextOrdinal || (i != 0 && !prev.less(key)) {
			return corrupt(s.name, "invalid row order or ordinal")
		}
		s.maxLineBytes = max(s.maxLineBytes, row.LineBytes)
		if i%step == 0 {
			s.points = append(s.points, seekPoint{key: key, position: pos})
		}
		search.add(key, pos, line)
		if buildEvents {
			if err := ctx.Err(); err != nil {
				return err
			}
			if event, ok := b.projector.Project(string(line)); ok {
				offset, skip := pos.Coordinates()
				b.postings = event.AppendPostings(b.postings, row.Time, row.Ordinal, offset, skip, 0)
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
	return nil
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

func (g *generation) validateOrdinals(ctx context.Context, buf []byte, total uint64, scratch *checkpoint.BlockScratch) error {
	byOrdinal := make([]*segment, len(g.segments))
	for i := range g.segments {
		byOrdinal[i] = &g.segments[i]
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
