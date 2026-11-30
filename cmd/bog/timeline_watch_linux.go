//go:build linux

package main

import (
	"context"
	"errors"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

var _ httpapi.TimelineWatchSource = (*retained)(nil)

type timelineWatchCapture struct {
	owner *retained
	view  *retainedView
}

func (s *retained) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (httpapi.TimelineWatchCapture, error) {
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	s.mu.Lock()
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	if errors.Is(err, checkpoint.ErrExhausted) {
		return nil, errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
	}
	if err != nil {
		return nil, err
	}
	return &timelineWatchCapture{owner: s, view: view}, nil
}

func (c *timelineWatchCapture) Close() error {
	err := c.view.close()
	c.owner.signalMaintenance()
	return err
}

func (c *timelineWatchCapture) NextOrdinal() uint64 { return c.view.tail.NextOrdinal() }

func (c *timelineWatchCapture) ScanBytes(baseline bool) uint64 {
	if baseline {
		return c.view.scanBound(timelineWatchPageSize)
	}
	frame, line := c.view.tail.ScanBounds()
	generation := c.view.reader.Generation()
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
	if from > through || through > c.NextOrdinal() || limit == 0 {
		return from, errors.New("invalid Watch ordinal range")
	}
	end := from + min(through-from, limit)
	covered := c.view.point.NextOrdinal
	if from < covered {
		q := history.Query{Start: filter.Start, End: filter.End}
		err := c.view.reader.ScanWatchDelta(ctx, q, from, min(covered, end), work, func(row checkpoint.BlockRow) error {
			return visit(watchSourceRow(row.Ordinal, row.Row))
		})
		if err != nil {
			return from, err
		}
	}
	if end > covered {
		err := c.view.tail.ScanWatchDelta(ctx, filter.Start, filter.End, max(covered, from), end, work, func(ordinal uint64, row store.Row) error {
			return visit(watchSourceRow(ordinal, row))
		})
		if err != nil {
			return from, err
		}
	}
	return end, nil
}

func (c *timelineWatchCapture) Neighbors(ctx context.Context, filter httpapi.PageFilter, through uint64, anchor httpapi.TimelineWatchPosition, work *store.QueryWork) (httpapi.TimelineWatchNeighbors, error) {
	var result httpapi.TimelineWatchNeighbors
	if through > c.NextOrdinal() {
		return result, errors.New("invalid Watch ordinal boundary")
	}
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
	if err := c.view.reader.WatchNeighbors(ctx, q, through, p, work, func(row checkpoint.BlockRow) error {
		return add(row.Ordinal, row.Row)
	}); err != nil {
		return result, err
	}
	if through <= c.view.point.NextOrdinal {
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
	err := c.view.tail.ScanWatchNeighbors(ctx, anchor.Time, through, work, needed, func(ordinal uint64, row store.Row) error {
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
