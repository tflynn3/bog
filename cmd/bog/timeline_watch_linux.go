//go:build linux

package main

import (
	"context"
	"errors"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

var (
	_ httpapi.TimelineWatchSource       = (*retained)(nil)
	_ httpapi.PatternChangeRowProjector = (*timelineWatchCapture)(nil)
)

type timelineWatchCapture struct {
	owner   *retained
	view    *retainedView
	scratch *history.WatchScanScratch // Owned by the replay worker when set.
}

func (s *retained) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (httpapi.TimelineWatchCapture, error) {
	return openRetainedWatch(ctx, work, s.pin, s)
}

func openRetainedWatch(ctx context.Context, work *store.QueryWork, pin func(context.Context) (*retainedView, error), owner *retained) (httpapi.TimelineWatchCapture, error) {
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	view, err := pin(ctx)
	if errors.Is(err, checkpoint.ErrExhausted) {
		return nil, errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
	}
	if err != nil {
		return nil, err
	}
	return &timelineWatchCapture{owner: owner, view: view}, nil
}

func (c *timelineWatchCapture) Close() error {
	err := c.view.close()
	c.owner.signalMaintenance()
	return err
}

func (c *timelineWatchCapture) NextOrdinal() uint64 {
	return c.view.offset + c.view.point.CommittedOrdinal
}

func (c *timelineWatchCapture) ProjectPatternChangeRow(row httpapi.TimelineWatchRow, work *store.QueryWork, memory store.QueryMemory, visit func(ingest.OCSFEvent) error) error {
	if row.Position.Ordinal >= c.NextOrdinal() {
		return errors.New("pattern change row is outside the timeline capture")
	}
	view := c.view
	if view.original != nil && row.Position.Ordinal < view.offset {
		view = view.original
	}
	// Include the built-in regexps' fixed working space and line-dependent
	// temporaries such as decoded audit commands and numeric parser copies.
	scratch := view.projector.ScanScratchBytes() + (256 << 10) + 4*uint64(len(row.Line))
	if err := memory.ReserveQueryBytes(scratch); err != nil {
		return err
	}
	defer memory.ReleaseQueryBytes(scratch)
	event, ok, err := view.projector.ProjectWithWork(row.Line, work)
	if err != nil {
		return err
	}
	if !ok {
		event = ingest.OCSFEvent{}
	}
	return visit(event)
}

func (c *timelineWatchCapture) ScanBytes(baseline bool) uint64 {
	if baseline {
		return c.view.scanBound(timelineWatchPageSize)
	}
	bound := c.view.watchScanBytes()
	if original := c.view.original; original != nil {
		bound = max(bound, original.watchScanBytes()) + 2*pageLineBytes
	}
	return bound
}

func (v *retainedView) watchScanBytes() uint64 {
	frame, line := v.tail.ScanBounds()
	generation := v.reader.Generation()
	line = max(line, generation.MaxLineBytes)
	// One payload and its decoder, one checkpoint read page/restart,
	// and at most two candidate context lines plus reusable line scratch.
	return (128 << 10) + 8*uint64(frame) + 8*uint64(line) + generation.RestartBytes
}

const timelineWatchPageSize = 128

func (c *timelineWatchCapture) Baseline(ctx context.Context, filter httpapi.PageFilter, work *store.QueryWork, visit func(httpapi.TimelineWatchRow) error) error {
	req := httpapi.PageRequest{Filter: filter, Limit: timelineWatchPageSize}
	var after *history.Position
	for {
		page, err := c.view.page(ctx, req, after, work)
		if err != nil {
			return err
		}
		for _, row := range page.Rows {
			pos, err := parsePagePosition(row.Position)
			if err != nil {
				return err
			}
			after = pos
			if err := visit(watchSourceRow(pos.Ordinal, row.Row)); err != nil {
				return err
			}
		}
		if !page.More {
			return ctx.Err()
		}
	}
}

func (c *timelineWatchCapture) Delta(ctx context.Context, filter httpapi.PageFilter, from, through, limit uint64, work *store.QueryWork, visit func(httpapi.TimelineWatchRow) error) (uint64, error) {
	return c.delta(ctx, filter, from, through, limit, work, history.WatchScanOptions{}, visit)
}

func (c *timelineWatchCapture) delta(ctx context.Context, filter httpapi.PageFilter, from, through, limit uint64, work *store.QueryWork, options history.WatchScanOptions, visit func(httpapi.TimelineWatchRow) error) (uint64, error) {
	if from > through || through > c.NextOrdinal() || limit == 0 {
		return from, errors.New("invalid Watch ordinal range")
	}
	options.Scratch = c.scratch
	end := from + min(through-from, limit)
	if original := c.view.original; original != nil {
		if from < c.view.offset {
			if err := original.watchDelta(ctx, filter, from, min(end, c.view.offset), work, options, visit); err != nil {
				return from, err
			}
		}
		if end > c.view.offset {
			err := c.view.watchDelta(ctx, filter, max(from, c.view.offset)-c.view.offset, end-c.view.offset, work, options, func(row httpapi.TimelineWatchRow) error {
				row.Position.Ordinal += c.view.offset
				return visit(row)
			})
			if err != nil {
				return from, err
			}
		}
	} else if err := c.view.watchDelta(ctx, filter, from, end, work, options, visit); err != nil {
		return from, err
	}
	return end, nil
}

func (v *retainedView) watchDelta(ctx context.Context, filter httpapi.PageFilter, from, end uint64, work *store.QueryWork, options history.WatchScanOptions, visit func(httpapi.TimelineWatchRow) error) error {
	covered := v.point.NextOrdinal
	if from < covered {
		q := history.Query{Start: filter.Start, End: filter.End}
		err := v.reader.ScanWatchDeltaWithOptions(ctx, q, from, min(covered, end), work, options, func(row checkpoint.BlockRow) error {
			return visit(watchSourceRow(row.Ordinal, row.Row))
		})
		if err != nil {
			return err
		}
	}
	if end > covered {
		from = max(covered, from)
		deliver := func(ordinal uint64, row store.Row) error { return visit(watchSourceRow(ordinal, row)) }
		if options.LineRead != nil {
			return v.scanObservedWatchTail(ctx, filter, from, end, work, options.LineRead, deliver)
		}
		return v.tail.ScanWatchDelta(ctx, filter.Start, filter.End, from, end, work, deliver)
	}
	return nil
}

func (v *retainedView) scanObservedWatchTail(ctx context.Context, filter httpapi.PageFilter, from, end uint64, work *store.QueryWork, lineRead func(), visit func(uint64, store.Row) error) error {
	if !filter.Start.Before(filter.End) {
		return work.Charge()
	}
	if err := work.Charge(v.tail.SeekWork()); err != nil {
		return err
	}
	// Scan streams decoded rows of overlapping, committed WAL frames. The
	// observer runs before time/ordinal filtering and before the visitor's
	// work or cancellation checks, so it also counts discarded rows.
	var next, frameEnd uint64
	err := v.tail.Scan(filter.Start, filter.End, func(frame wal.Frame) (bool, error) {
		if next != frameEnd {
			return false, errors.New("WAL Watch frame ordinal mismatch")
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
		if frame.NextOrdinal <= from || frame.FirstOrdinal >= end || frame.MaxTime.Before(filter.Start) || !frame.MinTime.Before(filter.End) {
			return false, nil
		}
		next, frameEnd = frame.FirstOrdinal, frame.NextOrdinal
		return true, work.Charge(uint64(frame.End-frame.Start+4095) / 4096)
	}, func(ordinal uint64, row store.Row) error {
		lineRead()
		if ordinal >= frameEnd {
			return errors.New("WAL Watch frame ordinal mismatch")
		}
		next = ordinal + 1
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1, (uint64(len(row.Line))+15)/16); err != nil {
			return err
		}
		if ordinal < from || ordinal >= end || row.TS.Before(filter.Start) || !row.TS.Before(filter.End) {
			return nil
		}
		return visit(ordinal, row)
	})
	if err != nil {
		return err
	}
	if next != frameEnd {
		return errors.New("WAL Watch frame ordinal mismatch")
	}
	return ctx.Err()
}

func (c *timelineWatchCapture) Neighbors(ctx context.Context, filter httpapi.PageFilter, through uint64, anchor httpapi.TimelineWatchPosition, work *store.QueryWork) (httpapi.TimelineWatchNeighbors, error) {
	if through > c.NextOrdinal() {
		return httpapi.TimelineWatchNeighbors{}, errors.New("invalid Watch ordinal boundary")
	}
	if c.view.original == nil {
		return c.view.watchNeighbors(ctx, filter, through, anchor, work)
	}
	result, err := c.view.original.watchNeighbors(ctx, filter, min(through, c.view.offset), anchor, work)
	if err != nil || through <= c.view.offset {
		return result, err
	}
	local := additionalPosition(history.Position{Time: anchor.Time, Ordinal: anchor.Ordinal}, c.view.offset)
	// A synthetic boundary at the preceding nanosecond excludes the
	// impossible local MaxUint64 ordinal and includes all preceding rows.
	b, err := c.view.watchNeighbors(ctx, filter, through-c.view.offset,
		httpapi.TimelineWatchPosition{Time: local.Time, Ordinal: local.Ordinal}, work)
	if err != nil {
		return result, err
	}
	if err := work.Charge(2); err != nil {
		return result, err
	}
	if b.HasPrevious {
		b.Previous.Position.Ordinal += c.view.offset
		if !result.HasPrevious || result.Previous.Position.Compare(b.Previous.Position) < 0 {
			result.Previous, result.HasPrevious = b.Previous, true
		}
	}
	if b.HasNext {
		b.Next.Position.Ordinal += c.view.offset
		if !result.HasNext || b.Next.Position.Compare(result.Next.Position) < 0 {
			result.Next, result.HasNext = b.Next, true
		}
	}
	return result, nil
}

func (v *retainedView) watchNeighbors(ctx context.Context, filter httpapi.PageFilter, through uint64, anchor httpapi.TimelineWatchPosition, work *store.QueryWork) (httpapi.TimelineWatchNeighbors, error) {
	var result httpapi.TimelineWatchNeighbors
	add := func(ordinal uint64, row store.Row) error {
		p := watchSourceRow(ordinal, row)
		switch p.Position.Compare(anchor) {
		case -1:
			if !result.HasPrevious || result.Previous.Position.Compare(p.Position) < 0 {
				result.Previous, result.HasPrevious = p, true
			}
		case 1:
			if !result.HasNext || p.Position.Compare(result.Next.Position) < 0 {
				result.Next, result.HasNext = p, true
			}
		}
		return nil
	}

	q := history.Query{Start: filter.Start, End: filter.End}
	p := history.Position{Time: anchor.Time, Ordinal: anchor.Ordinal}
	if err := v.reader.WatchNeighbors(ctx, q, through, p, work, func(row checkpoint.BlockRow) error {
		return add(row.Ordinal, row.Row)
	}); err != nil {
		return result, err
	}
	if through <= v.point.NextOrdinal {
		return result, nil
	}
	needed := func(f wal.Frame) bool {
		if f.MaxTime.Before(filter.Start) || !f.MinTime.Before(filter.End) {
			return false
		}
		lo := httpapi.TimelineWatchPosition{Time: f.MinTime, Ordinal: f.FirstOrdinal}
		hi := httpapi.TimelineWatchPosition{Time: f.MaxTime, Ordinal: min(f.NextOrdinal, through) - 1}
		previous := lo.Compare(anchor) < 0 && (!result.HasPrevious || hi.Compare(result.Previous.Position) > 0)
		next := hi.Compare(anchor) > 0 && (!result.HasNext || lo.Compare(result.Next.Position) < 0)
		return previous || next
	}
	err := v.tail.ScanWatchNeighbors(ctx, anchor.Time, through, work, needed, func(ordinal uint64, row store.Row) error {
		if row.TS.Before(filter.Start) || !row.TS.Before(filter.End) {
			return nil
		}
		return add(ordinal, row)
	})
	return result, err
}

func watchSourceRow(ordinal uint64, row store.Row) httpapi.TimelineWatchRow {
	return httpapi.TimelineWatchRow{Position: httpapi.TimelineWatchPosition{Time: row.TS, Ordinal: ordinal}, Line: row.Line}
}
