package wal

import (
	"context"
	"io"
	"math/bits"
	"runtime/trace"
	"sort"
	"strings"
	"time"

	"bog/internal/store"
)

// WholeFrame owns a verified frame's backing. The caller releases it after
// delivery, including if the payload cannot be used for the response.
type WholeFrame struct {
	data []byte
	Rows int
}

func (f WholeFrame) Payload() []byte {
	if f.data == nil {
		return nil
	}
	return f.data[frameHeader:]
}

func (f *WholeFrame) Release() {
	store.PutBatchBuffer(f.data)
	*f = WholeFrame{}
}

// ReadWholeFrame returns verified NDJSON when exactly one sorted frame
// intersects the requested range and every row in it fits the request. The
// optional allow callback runs after metadata selection and before any I/O.
func (c *Capture) ReadWholeFrame(ctx context.Context, start, end time.Time, maxRows, maxBytes int,
	work *store.QueryWork, allow func() (bool, error),
) (WholeFrame, error) {
	if err := ctx.Err(); err != nil {
		return WholeFrame{}, err
	}
	if !start.Before(end) || maxRows <= 0 || maxBytes < 64<<10 {
		return WholeFrame{}, nil
	}
	if len(c.lease.frames) == 0 {
		return WholeFrame{}, nil
	}
	if c.Ordered() {
		if err := work.Charge(2); err != nil {
			return WholeFrame{}, err
		}
		bounds := &c.lease.bounds
		if bounds.maxTime.Before(start) || !bounds.minTime.Before(end) {
			return WholeFrame{}, nil
		}
	}
	var match *Frame
	err := c.visitLiteralFrames(start, end, work, func(f *Frame) error {
		if err := work.Charge(1); err != nil {
			return err
		}
		if f.MaxTime.Before(start) || !f.MinTime.Before(end) {
			return nil
		}
		size := f.End - f.Start - frameHeader
		if match != nil || !f.Ordered || f.MinTime.Before(start) || !f.MaxTime.Before(end) ||
			size < 64<<10 || size > int64(maxBytes) || f.NextOrdinal-f.FirstOrdinal > uint64(maxRows) {
			return io.EOF
		}
		match = f
		return nil
	})
	if err == io.EOF || err == nil && match == nil {
		return WholeFrame{}, nil
	}
	if err != nil {
		return WholeFrame{}, err
	}
	if allow != nil {
		ok, err := allow()
		if !ok || err != nil {
			return WholeFrame{}, err
		}
	}
	size := match.End - match.Start
	count := int(match.NextOrdinal - match.FirstOrdinal)
	if err = work.Charge(uint64((size+4095)/4096), uint64(count)); err != nil {
		return WholeFrame{}, err
	}
	data := store.TakeBatchBuffer(int(size))
	err = c.withCaptureFile(func(input io.ReaderAt) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		defer trace.StartRegion(ctx, "query.wal-verify").End()
		return match.readVerified(input, data)
	})
	if err != nil {
		store.PutBatchBuffer(data)
		return WholeFrame{}, err
	}
	return WholeFrame{data: data, Rows: count}, nil
}

// A small number of monotone runs keeps in-order intake and interleaved
// backfill independently seekable. A frame belongs to one run or to the
// exact-scan overflow, so storage is one frame index per committed frame.
// Captures copy the slice headers. Published entries are never overwritten.
type frameTimeIndex struct {
	runs     [8][]uint32
	overflow []uint32
	windows  []frameTimeWindow
}

// Sparse backfill can fill every monotone run. Summarize complete groups
// of remaining frames without changing any entries that a capture can see.
const frameTimeWindowSize = 32

type frameTimeWindow struct{ start, end time.Time }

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
	if n := len(index.overflow); n%frameTimeWindowSize == 0 {
		window := frameTimeWindow{frame.MinTime, frame.MaxTime}
		for _, id := range index.overflow[n-frameTimeWindowSize : n-1] {
			f := &prefix[id]
			if f.MinTime.Before(window.start) {
				window.start = f.MinTime
			}
			if f.MaxTime.After(window.end) {
				window.end = f.MaxTime
			}
		}
		index.windows = append(index.windows, window)
	}
}

func (index *frameTimeIndex) covers(n int) bool {
	count := len(index.overflow)
	for _, run := range index.runs {
		count += len(run)
	}
	return count == n
}

// QueryScanBounds refines the reservation for a time window against the
// current WAL. A capture can advance before the query starts, so the
// caller also checks the reservation against the pinned view.
func (l *Log) QueryScanBounds(start, end time.Time) (frameBytes, lineBytes int) {
	l.mu.Lock()
	if l.captures == nil {
		bounds := l.bounds
		l.mu.Unlock()
		return bounds.forRange(start, end)
	}
	// A preflight reads only immutable frame and time-index prefixes. It
	// needs neither a file pin nor the writer's lock during traversal.
	lease := captureLease{frames: l.frames, bounds: l.bounds, times: l.captures.times}
	l.mu.Unlock()
	view := Capture{lease: &lease}
	return view.QueryScanBounds(start, end)
}

// QueryScanBounds considers only overlapping frame metadata. An unrelated
// large frame can otherwise make several narrow reads contend for the entire
// scan pool. Stop after bounded planning work and retain the conservative
// reservation whenever the full window could not be checked.
func (c *Capture) QueryScanBounds(start, end time.Time) (frameBytes, lineBytes int) {
	maxFrame, maxLine := c.ScanBoundsInRange(start, end)
	if maxFrame == 0 || maxFrame <= 64<<10 && maxLine <= 256 ||
		!c.lease.bounds.minTime.Before(start) && c.lease.bounds.maxTime.Before(end) {
		return maxFrame, maxLine
	}
	work := store.NewQueryWork(context.Background(), 128)
	err := c.visitLiteralFrames(start, end, work, func(f *Frame) error {
		if err := work.Charge(1); err != nil {
			return err
		}
		if !f.MaxTime.Before(start) && f.MinTime.Before(end) {
			frameBytes = max(frameBytes, int(f.End-f.Start-frameHeader))
			lineBytes = max(lineBytes, f.MaxLineBytes)
		}
		return nil
	})
	if err != nil {
		return maxFrame, maxLine
	}
	return frameBytes, lineBytes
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
	return c.scanLiteral(ctx, start, end, literal, after, work, visit, nil)
}

// ScanRecentPage uses published, immutable rows for narrow page lookups
// when their captured frames are still in the cache. All other frames use
// the same verified scan as ScanLiteral.
func (c *Capture) ScanRecentPage(ctx context.Context, start, end time.Time, literal string, after *store.TailPosition,
	work *store.QueryWork, visit func(uint64, store.Row) error,
) error {
	return c.scanLiteral(ctx, start, end, literal, after, work, visit, c.lease.recent)
}

func (c *Capture) scanLiteral(ctx context.Context, start, end time.Time, literal string, after *store.TailPosition,
	work *store.QueryWork, visit func(uint64, store.Row) error, recent *recentFrameCache,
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
		match := func(ordinal uint64, row store.Row, cached bool) error {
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
			if cached {
				// A page can outlive the cache entry. Retain only the
				// matched text, which is covered by its scan reservation.
				if err := work.Charge(uint64(len(row.Line))); err != nil {
					return err
				}
				row.Line = strings.Clone(row.Line)
			}
			return visit(ordinal, row)
		}
		matchDecoded := func(ordinal uint64, row store.Row) error { return match(ordinal, row, false) }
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
			if frame.search != nil && frame.search.filter.BitmapBytes() != 0 && probeCount != 0 {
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
			if trace.IsEnabled() {
				trace.Logf(ctx, "query.wal-frame", "%d", frame.End-frame.Start)
			}
			if err := work.Charge(uint64(frame.End-frame.Start+4095)/4096, frame.NextOrdinal-frame.FirstOrdinal); err != nil {
				return err
			}
			if rows := recent.lookup(frame); rows != nil {
				defer trace.StartRegion(ctx, "query.wal-recent-rows").End()
				first := 0
				if frame.Ordered {
					first = sort.Search(len(rows), func(i int) bool { return !rows[i].TS.Before(start) })
				}
				for i, row := range rows[first:] {
					if frame.Ordered && !row.TS.Before(end) {
						break
					}
					if err := match(frame.FirstOrdinal+uint64(first+i), row, true); err != nil {
						return err
					}
				}
				return nil
			}
			return reader.scanLiteral(ctx, frame, start, end, work, matchDecoded)
		})
		if err != nil {
			return err
		}
		return ctx.Err()
	})
}

func (c *Capture) visitLiteralFrames(start, end time.Time, work *store.QueryWork, visit func(*Frame) error) error {
	frames := c.lease.frames
	if len(frames) == 0 {
		return work.Charge()
	}
	if !c.Ordered() {
		if err := work.Charge(2); err != nil {
			return err
		}
		bounds := &c.lease.bounds
		if bounds.maxTime.Before(start) || !bounds.minTime.Before(end) {
			return nil
		}
	}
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
	overflow := index.overflow
	for _, window := range index.windows {
		ids := overflow[:frameTimeWindowSize]
		overflow = overflow[frameTimeWindowSize:]
		if err := work.Charge(2); err != nil {
			return err
		}
		if window.end.Before(start) || !window.start.Before(end) {
			continue
		}
		for _, id := range ids {
			if err := visit(&frames[id]); err != nil {
				return err
			}
		}
	}
	for _, id := range overflow {
		if err := visit(&frames[id]); err != nil {
			return err
		}
	}
	return nil
}
