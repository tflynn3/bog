package history

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
	"os"
	"sort"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

// Each range starts at a raw row or a dictionary restart. Bounds are derived
// from validated records, so sparse, timestamp-sorted segments can prune
// already-consumed ordinals without opening their restart blocks.
type watchOrdinalRange struct {
	start       checkpoint.BlockPosition
	first, last uint64
}

type watchRangeBuilder struct {
	ranges       []watchOrdinalRange
	target, size int
}

func newWatchRangeBuilder(info checkpoint.BlockInfo) watchRangeBuilder {
	const maxRanges = 32
	return watchRangeBuilder{
		ranges: make([]watchOrdinalRange, 0, min(maxRanges, info.Rows)),
		target: (info.DecodedSize + maxRanges - 1) / maxRanges,
	}
}

func (b *watchRangeBuilder) add(start checkpoint.BlockPosition, row checkpoint.BlockRecord) {
	_, skip := start.Coordinates()
	if len(b.ranges) == 0 || (skip == 0 && b.size >= b.target && len(b.ranges) < cap(b.ranges)) {
		b.ranges = append(b.ranges, watchOrdinalRange{start: start, first: row.Ordinal, last: row.Ordinal})
		b.size = 0
	}
	r := &b.ranges[len(b.ranges)-1]
	r.first, r.last = min(r.first, row.Ordinal), max(r.last, row.Ordinal)
	b.size += row.LineBytes + 24 // Raw block row header.
}

func (s *segment) indexWatchOrdinals(ctx context.Context, dir *os.File, data []byte, scratch *checkpoint.BlockScratch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.readAt(dir, data, 0); err != nil {
		return err
	}
	var input bytes.Reader
	input.Reset(data)
	cursor := s.block.Cursor(&input, s.block.Start())
	watch := newWatchRangeBuilder(s.block.Info)
	for !cursor.AtEnd() {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := cursor.Position()
		row, err := cursor.Next(scratch)
		if err != nil {
			return segmentError(s.name, err)
		}
		watch.add(start, row)
	}
	s.watch = watch.ranges
	return nil
}

// ScanWatchDelta reads matching ordinals below the checkpoint boundary. Segment
// metadata prunes consumed runs. In sparse runs only eligible rows load lines.
func (r *Reader) ScanWatchDelta(ctx context.Context, q Query, from, through uint64, work *store.QueryWork, visit func(checkpoint.BlockRow) error) error {
	return r.ScanWatchDeltaWithScratch(ctx, q, from, through, work, nil, visit)
}

// WatchScanScratch holds bounded decode buffers for serial delta scans. Its
// zero value is ready to use. It holds no generation references between scans.
type WatchScanScratch struct {
	block      *checkpoint.BlockScratch
	line, page []byte
}

// ScanWatchDeltaWithScratch reuses buffers across captures. The caller owns
// scratch exclusively until the scan returns. Nil uses per-scan buffers.
// Visited rows may be retained.
func (r *Reader) ScanWatchDeltaWithScratch(ctx context.Context, q Query, from, through uint64, work *store.QueryWork, scratch *WatchScanScratch, visit func(checkpoint.BlockRow) error) error {
	return r.ScanWatchDeltaWithOptions(ctx, q, from, through, work, WatchScanOptions{Scratch: scratch}, visit)
}

// WatchScanOptions configures a single synchronous delta traversal.
type WatchScanOptions struct {
	// Scratch may be reused by the caller after the scan returns.
	Scratch *WatchScanScratch
	// Select runs after time and ordinal checks and before ReadLine. It may
	// inspect the current record without advancing or retaining the cursor.
	// It must admit inconclusive rows and charge its work to the scan budget.
	Select func(*checkpoint.BlockCursor, checkpoint.BlockRecord) (bool, error)
	// LineRead runs once per successful ReadLine, before visiting the row.
	// The cursor reads one line at a time, including for legacy block formats.
	LineRead func()

	// LiveStats observes decoded row bytes and successful line reads.
	LiveStats *LiveScanStats
	allTimes  bool
}

// ScanWatchDeltaWithOptions visits the same pinned ranges as ScanWatchDelta,
// with optional selection on the current record and observation of line reads.
func (r *Reader) ScanWatchDeltaWithOptions(ctx context.Context, q Query, from, through uint64, work *store.QueryWork, options WatchScanOptions, visit func(checkpoint.BlockRow) error) error {
	return r.scanWatchOrdinals(ctx, q, from, through, work, options, visit)
}

// ScanWatchOrdinals visits the checkpoint rows in [from, through) at all
// timestamps. Visits follow segment order, which can differ from append order.
func (r *Reader) ScanWatchOrdinals(ctx context.Context, from, through uint64, options WatchScanOptions, visit func(checkpoint.BlockRow) error) error {
	options.allTimes = true
	return r.scanWatchOrdinals(ctx, Query{}, from, through, nil, options, visit)
}

func (r *Reader) scanWatchOrdinals(ctx context.Context, q Query, from, through uint64, work *store.QueryWork, options WatchScanOptions, visit func(checkpoint.BlockRow) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if from >= through || !options.allTimes && !q.Start.Before(q.End) {
		return work.Charge()
	}
	if options.Scratch == nil {
		options.Scratch = &WatchScanScratch{}
	}
	scratch := options.Scratch
	if scratch.block == nil {
		block := checkpoint.NewIndexedBlockScratch(work)
		scratch.block = &block
	} else {
		scratch.block.Work = work
	}
	defer func() { scratch.block.Work = nil }()
	return r.withScanGeneration(func(g *generation) error {
		segments := g.segments
		if options.allTimes {
			segments = g.liveOrdinalSegments(from, through)
		}
		for i := range segments {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			s := &segments[i]
			if s.last < from || s.first >= through || !options.allTimes && (s.hi.Before(q.Start) || !s.lo.Before(q.End)) {
				continue
			}
			if err := s.scanWatchOrdinals(ctx, g.dir, q, from, through, work, options, visit); err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

func (s *segment) scanWatchOrdinals(ctx context.Context, dir *os.File, q Query, from, through uint64, work *store.QueryWork, options WatchScanOptions, visit func(checkpoint.BlockRow) error) (err error) {
	f, err := s.openCaptured(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	scratch := options.Scratch
	source := segmentSource{seg: s, dir: dir, pinned: f, page: scratch.page[:0]}
	defer func() { scratch.page = source.page[:0] }()
	ranges := s.watch
	if len(ranges) == 0 {
		ranges = []watchOrdinalRange{{start: s.block.Start(), first: s.first, last: s.last}}
	}
	cur := s.block.Cursor(&source, ranges[0].start)
	for i, r := range ranges {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		if r.last < from || r.first >= through {
			continue
		}
		// Adjacent eligible ranges can reuse the cursor's restart buffer
		// and columns. Seek again only when pruning leaves a gap.
		if cur.Position() != r.start {
			cur = s.block.Cursor(&source, r.start)
		}
		for !cur.AtEnd() && (i+1 == len(ranges) || cur.Position() != ranges[i+1].start) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			row, err := cur.Next(scratch.block)
			if err != nil {
				return segmentError(s.name, err)
			}
			if options.LiveStats != nil {
				options.LiveStats.DecodedBytes += uint64(row.LineBytes)
			}
			if !options.allTimes && !row.Time.Before(q.End) {
				return nil
			}
			if row.Ordinal < from || row.Ordinal >= through || !options.allTimes && row.Time.Before(q.Start) {
				continue
			}
			if options.Select != nil {
				selected, err := options.Select(&cur, row)
				if err != nil {
					return err
				}
				if !selected {
					continue
				}
			}
			raw, err := watchReadLine(&cur, row, &scratch.line, work)
			if err != nil {
				return err
			}
			if options.LiveStats != nil {
				options.LiveStats.CopiedBytes += uint64(row.LineBytes)
			}
			if options.LineRead != nil {
				options.LineRead()
			}
			if err := visit(raw); err != nil {
				return err
			}
		}
	}
	return nil
}

// WatchNeighbors seeks around the anchor in each overlapping run and reads
// raw text only for the two winning positions across all checkpoint runs.
func (r *Reader) WatchNeighbors(ctx context.Context, q Query, through uint64, anchor Position, work *store.QueryWork, visit func(checkpoint.BlockRow) error) error {
	type locator struct {
		segment *segment
		point   checkpoint.BlockPosition
		key     Position
	}
	return r.withScanGeneration(func(g *generation) error {
		var previous, next locator
		scratch := checkpoint.NewIndexedBlockScratch(work)
		for i := range g.segments {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			s := &g.segments[i]
			if s.first >= through || s.hi.Before(q.Start) || !s.lo.Before(q.End) {
				continue
			}
			canPrecede := !anchor.Time.Before(s.lo) && (previous.segment == nil || !s.hi.Before(previous.key.Time))
			canFollow := !s.hi.Before(anchor.Time) && (next.segment == nil || !next.key.Time.Before(s.lo))
			if !canPrecede && !canFollow {
				continue
			}
			lower := anchor
			// With a limited prefix, a rejected row near the seek may
			// hide an eligible predecessor to its left.
			if canPrecede && s.last >= through {
				lower = Position{Time: q.Start}
				if previous.segment != nil {
					lower = previous.key
				}
			}
			point, err := s.watchSeek(lower, work)
			if err != nil {
				return err
			}
			err = s.withWatchCursor(g.dir, point, func(cur checkpoint.BlockCursor) error {
				for !cur.AtEnd() {
					if err := work.Charge(1); err != nil {
						return err
					}
					pos := cur.Position()
					row, err := cur.Next(&scratch)
					if err != nil {
						return err
					}
					key := Position{Time: row.Time, Ordinal: row.Ordinal}
					if !key.Time.Before(q.End) || (next.segment != nil && !key.less(next.key)) {
						break
					}
					if row.Ordinal >= through || row.Time.Before(q.Start) {
						continue
					}
					if key.less(anchor) {
						if canPrecede && (previous.segment == nil || previous.key.less(key)) {
							previous = locator{s, pos, key}
						}
					} else if anchor.less(key) {
						if canFollow {
							next = locator{s, pos, key}
						}
						break // This run is in timeline order.
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		var line []byte
		for _, found := range [...]locator{previous, next} {
			if found.segment == nil {
				continue
			}
			if err := found.segment.withWatchCursor(g.dir, found.point, func(cur checkpoint.BlockCursor) error {
				if err := work.Charge(1); err != nil {
					return err
				}
				row, err := cur.Next(&scratch)
				if err != nil {
					return err
				}
				raw, err := watchReadLine(&cur, row, &line, work)
				if err != nil {
					return err
				}
				return visit(raw)
			}); err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

func (s *segment) watchSeek(lower Position, work *store.QueryWork) (checkpoint.BlockPosition, error) {
	if err := work.Charge(uint64(bits.Len(uint(len(s.points))))); err != nil {
		return checkpoint.BlockPosition{}, err
	}
	i := sort.Search(len(s.points), func(i int) bool { return !s.points[i].key.less(lower) })
	return s.points[max(0, i-1)].position, nil
}

func (s *segment) withWatchCursor(dir *os.File, point checkpoint.BlockPosition, scan func(checkpoint.BlockCursor) error) (err error) {
	f, err := s.openCaptured(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	// Reuse the ordinary segment read-ahead without reopening the file for
	// every page of a narrow seek.
	source := segmentSource{seg: s, dir: dir, pinned: f}
	return scan(s.block.Cursor(&source, point))
}

func watchReadLine(cur *checkpoint.BlockCursor, row checkpoint.BlockRecord, scratch *[]byte, work *store.QueryWork) (checkpoint.BlockRow, error) {
	if err := work.Charge(uint64(row.LineBytes)); err != nil {
		return checkpoint.BlockRow{}, err
	}
	if cap(*scratch) < row.LineBytes {
		*scratch = make([]byte, row.LineBytes)
	}
	line := (*scratch)[:row.LineBytes]
	if err := cur.ReadLine(line); err != nil {
		return checkpoint.BlockRow{}, err
	}
	return checkpoint.BlockRow{Row: store.Row{TS: row.Time, Line: string(line)}, Ordinal: row.Ordinal}, nil
}
