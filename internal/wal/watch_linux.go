package wal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/bits"
	"sort"
	"time"

	"bog/internal/store"
)

func (c *Capture) watchFrameRange(from, through uint64, work *store.QueryWork) ([]Frame, error) {
	frames := c.lease.frames
	if err := work.Charge(2 * uint64(bits.Len(uint(len(frames))))); err != nil {
		return nil, err
	}
	lo := sort.Search(len(frames), func(i int) bool { return frames[i].NextOrdinal > from })
	hi := sort.Search(len(frames), func(i int) bool { return frames[i].FirstOrdinal >= through })
	return frames[lo:hi], nil
}

// ScanWatchDelta binary-seeks to the first unconsumed frame. At a partial
// frame boundary it skips consumed physical lines before JSON decoding.
func (c *Capture) ScanWatchDelta(ctx context.Context, start, end time.Time, from, through uint64, work *store.QueryWork, visit func(uint64, store.Row) error) error {
	if !start.Before(end) {
		return work.Charge()
	}
	return c.scanWatchFrames(ctx, from, through, work, func(f Frame) bool {
		return !f.MaxTime.Before(start) && f.MinTime.Before(end)
	}, func(ordinal uint64, row store.Row) error {
		if row.TS.Before(start) || !row.TS.Before(end) {
			return nil
		}
		return visit(ordinal, row)
	})
}

var errStopOrdinalScan = errors.New("WAL ordinal scan stopped")

// ScanAppendOrdinals visits the captured WAL rows in append order. The
// visitor can finish early after filling its bounded output.
func (c *Capture) ScanAppendOrdinals(ctx context.Context, from, through uint64, visit func(uint64, store.Row) (bool, error)) error {
	return c.scanWatchFrames(ctx, from, through, nil, nil, func(ordinal uint64, row store.Row) error {
		more, err := visit(ordinal, row)
		if err == nil && !more {
			return errStopOrdinalScan
		}
		return err
	})
}

func (c *Capture) scanWatchFrames(ctx context.Context, from, through uint64, work *store.QueryWork, needed func(Frame) bool, visit func(uint64, store.Row) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if from >= through {
		return work.Charge()
	}
	frames, err := c.watchFrameRange(from, through, work)
	if err != nil {
		return err
	}
	return c.withCaptureFile(func(input io.ReaderAt) error {
		reader := watchFrameReader{input: input, work: work}
		for _, f := range frames {
			if err := work.Charge(1); err != nil {
				return err
			}
			if needed != nil && !needed(f) {
				continue
			}
			if err := reader.scan(ctx, f, from, through, visit); err == errStopOrdinalScan {
				return ctx.Err()
			} else if err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

// ScanUnfilteredPrefix visits a time window in an unordered capture. Once
// the caller has a page and a lookahead, excluded returns the earliest row
// known to fall beyond the page. Frames at or after that key cannot change it.
func (c *Capture) ScanUnfilteredPrefix(ctx context.Context, start, end time.Time, after *store.TailPosition,
	work *store.QueryWork, excluded func() (store.TailPosition, bool), visit func(uint64, store.Row) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if after != nil && after.Time.After(start) {
		start = after.Time
	}
	if !start.Before(end) {
		return work.Charge()
	}
	return c.withCaptureFile(func(input io.ReaderAt) error {
		reader := frameRowReader{input: input}
		err := c.visitLiteralFrames(start, end, work, func(f *Frame) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			if f.MaxTime.Before(start) || !f.MinTime.Before(end) ||
				after != nil && f.MaxTime.Equal(after.Time) && f.NextOrdinal-1 <= after.Ordinal {
				return nil
			}
			if cut, ok := excluded(); ok && (f.MinTime.After(cut.Time) ||
				f.MinTime.Equal(cut.Time) && f.FirstOrdinal >= cut.Ordinal) {
				return nil
			}
			if err := work.Charge(uint64(f.End-f.Start+4095)/4096, f.NextOrdinal-f.FirstOrdinal); err != nil {
				return err
			}
			return reader.scanLiteral(ctx, f, start, end, work, func(ordinal uint64, row store.Row) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if row.TS.Before(start) || !row.TS.Before(end) ||
					after != nil && row.TS.Equal(after.Time) && ordinal <= after.Ordinal {
					return nil
				}
				return visit(ordinal, row)
			})
		})
		if err != nil {
			return err
		}
		return ctx.Err()
	})
}

// ScanWatchNeighbors examines promising frames first, so their rows can
// eliminate distant frames before decoding. needed may tighten as visit finds
// closer neighbors. It must conservatively include every frame that can win.
func (c *Capture) ScanWatchNeighbors(ctx context.Context, anchor time.Time, through uint64, work *store.QueryWork, needed func(Frame) bool, visit func(uint64, store.Row) error) error {
	if through == 0 {
		return work.Charge()
	}
	frames, err := c.watchFrameRange(0, through, work)
	if err != nil || len(frames) == 0 {
		return err
	}
	if c.Ordered() {
		// Walk outwards from a timestamp seek. Visits tighten the bound
		// separately on each side of the anchor.
		if err := work.Charge(uint64(bits.Len(uint(len(frames))))); err != nil {
			return err
		}
		pivot := sort.Search(len(frames), func(i int) bool { return !frames[i].MaxTime.Before(anchor) })
		return c.withCaptureFile(func(input io.ReaderAt) error {
			reader := watchFrameReader{input: input, work: work}
			scan := func(f Frame) (bool, error) {
				if err := work.Charge(1); err != nil {
					return false, err
				}
				if !needed(f) {
					return false, nil
				}
				return true, reader.scan(ctx, f, f.FirstOrdinal, through, visit)
			}
			for _, f := range frames[pivot:] {
				found, err := scan(f)
				if err != nil {
					return err
				}
				if !found && f.MinTime.After(anchor) {
					break
				}
			}
			for i := pivot - 1; i >= 0; i-- {
				found, err := scan(frames[i])
				if err != nil {
					return err
				}
				if !found {
					break
				}
			}
			return ctx.Err()
		})
	}

	return c.withCaptureFile(func(input io.ReaderAt) error {
		reader := watchFrameReader{input: input, work: work}
		previous, next := -1, -1
		for i, f := range frames {
			if err := work.Charge(1); err != nil {
				return err
			}
			if !needed(f) {
				continue
			}
			if !anchor.Before(f.MinTime) && (previous == -1 || !f.MaxTime.Before(frames[previous].MaxTime)) {
				previous = i
			}
			if !f.MaxTime.Before(anchor) && (next == -1 || f.MinTime.Before(frames[next].MinTime)) {
				next = i
			}
		}
		if next == previous {
			next = -1
		}
		for _, i := range [...]int{previous, next} {
			if i != -1 && needed(frames[i]) {
				f := frames[i]
				if err := reader.scan(ctx, f, f.FirstOrdinal, through, visit); err != nil {
					return err
				}
			}
		}
		for i := len(frames) - 1; i >= 0; i-- {
			if err := work.Charge(1); err != nil {
				return err
			}
			if i == previous || i == next || !needed(frames[i]) {
				continue
			}
			f := frames[i]
			if err := reader.scan(ctx, f, f.FirstOrdinal, through, visit); err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

type watchFrameReader struct {
	input   io.ReaderAt
	work    *store.QueryWork
	header  [frameHeader]byte
	payload []byte
}

func (r *watchFrameReader) scan(ctx context.Context, f Frame, from, through uint64, visit func(uint64, store.Row) error) error {
	bytes := f.End - f.Start
	if err := r.work.Charge(uint64(bytes+4095) / 4096); err != nil {
		return err
	}
	if err := readFrame(io.NewSectionReader(r.input, f.Start, bytes), f.Start, f.End, &r.header, &r.payload); err != nil {
		return err
	}
	lo, hi := max(from, f.FirstOrdinal), min(through, f.NextOrdinal)
	data := r.payload
	if lo != f.FirstOrdinal || hi != f.NextOrdinal {
		var err error
		data, err = watchFrameRows(ctx, data, lo-f.FirstOrdinal, hi-f.FirstOrdinal)
		if err != nil {
			return err
		}
	}
	ordinal := lo
	err := store.VisitDecoded(data, func(row store.Row) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.work.Charge(1, (uint64(len(row.Line))+15)/16); err != nil {
			return err
		}
		pos := ordinal
		ordinal++
		return visit(pos, row)
	})
	if err == nil && ordinal != hi {
		return errors.New("WAL Watch frame ordinal mismatch")
	}
	return err
}

func watchFrameRows(ctx context.Context, data []byte, lo, hi uint64) ([]byte, error) {
	start, end, err := watchFrameRowBounds(ctx, data, lo, hi)
	if err != nil {
		return nil, err
	}
	return data[start:end], nil
}

func watchFrameRowBounds(ctx context.Context, data []byte, lo, hi uint64) (start, end int, err error) {
	var ordinal uint64
	for off := 0; off < len(data); {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		line, rest, _ := bytes.Cut(data[off:], []byte{'\n'})
		if len(bytes.TrimSpace(line)) != 0 {
			if ordinal == lo {
				start = off
			}
			ordinal++
			if ordinal == hi {
				return start, len(data) - len(rest), nil
			}
		}
		off = len(data) - len(rest)
	}
	return 0, 0, errors.New("WAL Watch frame ordinal mismatch")
}
