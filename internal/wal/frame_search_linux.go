package wal

import (
	"context"
	"io"
	"math/bits"
	"sort"
	"strings"
	"time"

	"bog/internal/store"
)

// A small number of monotone runs keeps in-order intake and interleaved
// backfill independently seekable. A frame belongs to one run or to the
// exact-scan overflow, so storage is one frame index per committed frame.
// Captures copy the slice headers. Published entries are never overwritten.
type frameTimeIndex struct {
	runs     [4][]uint32
	overflow []uint32
}

func (index *frameTimeIndex) add(frame Frame, prefix []Frame) {
	id := uint32(len(prefix))
	for i, run := range index.runs {
		if len(run) != 0 {
			last := &prefix[run[len(run)-1]]
			if frame.MinTime.Before(last.MinTime) || frame.MaxTime.Before(last.MaxTime) {
				continue
			}
		}
		index.runs[i] = append(run, id)
		return
	}
	index.overflow = append(index.overflow, id)
}

func (index *frameTimeIndex) covers(n int) bool {
	count := len(index.overflow)
	for _, run := range index.runs {
		count += len(run)
	}
	return count == n
}

// ScanLiteral visits original rows matching a case-sensitive substring in
// [start, end) and strictly after the optional (timestamp, ordinal) position.
// An empty literal includes every eligible row. Ordered captures visit in
// timestamp and ordinal order. Unordered captures may visit in any order.
// The scan stops on cancellation, work exhaustion, or a read or visitor error.
// It holds the captured file and its metadata for the full operation.
func (c *Capture) ScanLiteral(ctx context.Context, start, end time.Time, literal string, after *store.TailPosition,
	work *store.QueryWork, visit func(uint64, store.Row) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.withCaptureFile(func(input io.ReaderAt) error {
		if after != nil && after.Time.After(start) {
			start = after.Time
		}
		if !start.Before(end) {
			return work.Charge()
		}

		reader := frameRowReader{input: input}
		probeCount := uint64(store.RetainedByteGramProbeCount(literal))
		var probes store.RetainedByteGramProbes
		match := func(ordinal uint64, row store.Row) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if row.TS.Before(start) || !row.TS.Before(end) ||
				after != nil && row.TS.Equal(after.Time) && ordinal <= after.Ordinal {
				return nil
			}
			if literal != "" {
				if err := work.Charge(uint64(len(row.Line))); err != nil {
					return err
				}
				if !strings.Contains(row.Line, literal) {
					return nil
				}
			}
			return visit(ordinal, row)
		}
		err := c.visitLiteralFrames(start, end, work, func(frame *Frame) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			if frame.MaxTime.Before(start) || !frame.MinTime.Before(end) ||
				after != nil && frame.MaxTime.Equal(after.Time) && frame.NextOrdinal-1 <= after.Ordinal {
				return nil
			}
			if frame.search != nil && probeCount != 0 {
				if probes.Count() == 0 {
					if err := work.Charge(probeCount); err != nil {
						return err
					}
					probes = store.PrepareRetainedByteGramProbes(make([]uint64, probeCount), literal)
				}
				if err := work.Charge(probeCount); err != nil {
					return err
				}
				// The operation pins the tail, which owns this immutable
				// filter. Frame.MayContain also supports unpinned values.
				if !frame.search.filter.MayContain(probes) {
					return nil
				}
			}
			if err := work.Charge(uint64(frame.End-frame.Start+4095)/4096, frame.NextOrdinal-frame.FirstOrdinal); err != nil {
				return err
			}
			return reader.scan(frame, match)
		})
		if err != nil {
			return err
		}
		return ctx.Err()
	})
}

func (c *Capture) visitLiteralFrames(start, end time.Time, work *store.QueryWork, visit func(*Frame) error) error {
	frames := c.lease.frames
	index := &c.lease.times
	if c.Ordered() || !index.covers(len(frames)) {
		frames, err := c.framesInRange(start, end, work)
		if err != nil {
			return err
		}
		for i := range frames {
			if err := visit(&frames[i]); err != nil {
				return err
			}
		}
		return nil
	}
	for _, run := range index.runs {
		if len(run) == 0 {
			continue
		}
		if err := work.Charge(2); err != nil {
			return err
		}
		if frames[run[len(run)-1]].MaxTime.Before(start) || !frames[run[0]].MinTime.Before(end) {
			continue
		}
		if err := work.Charge(uint64(2 * bits.Len(uint(len(run))))); err != nil {
			return err
		}
		lo := sort.Search(len(run), func(i int) bool { return !frames[run[i]].MaxTime.Before(start) })
		hi := lo + sort.Search(len(run)-lo, func(i int) bool { return !frames[run[lo+i]].MinTime.Before(end) })
		for _, id := range run[lo:hi] {
			if err := visit(&frames[id]); err != nil {
				return err
			}
		}
	}
	for _, id := range index.overflow {
		if err := visit(&frames[id]); err != nil {
			return err
		}
	}
	return nil
}
