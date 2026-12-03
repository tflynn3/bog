package main

import (
	"context"
	"errors"
	"io"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
	"bog/internal/wal"
)

const (
	liveReplayRows  = 1024
	liveReplayBytes = 512 << 10
)

type retainedLive struct {
	owner     *retained
	queue     *wal.LiveSubscription
	next      uint64
	replaying bool
	scratch   history.WatchScanScratch
}

func (s *retainedLive) Close() { s.queue.Close() }

func (s *retainedLive) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	if len(dst) == 0 {
		return 0, io.ErrShortBuffer
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if !s.replaying {
			n, err := s.queue.NextBatch(ctx, dst)
			if !errors.Is(err, wal.ErrLiveOverflow) {
				s.next += uint64(n)
				return n, err
			}
			s.replaying = true
		}
		resumed, err := s.queue.Resume(s.next)
		if err != nil {
			return 0, err
		}
		if resumed {
			s.replaying = false
			s.scratch = history.WatchScanScratch{}
			continue
		}
		n, err := s.replay(ctx, dst)
		s.next += uint64(n)
		return n, err
	}
}

func (s *retainedLive) replay(ctx context.Context, dst []store.Row) (n int, err error) {
	clear(dst)
	view, err := s.pinReplay(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		err = errors.Join(err, view.close())
		s.owner.signalPinRelease()
		if err != nil {
			clear(dst)
			n = 0
		}
	}()
	if view.point.CommittedOrdinal <= s.next {
		return 0, errors.New("live replay capture did not advance")
	}
	width := min(view.point.CommittedOrdinal-s.next, uint64(len(dst)), liveReplayRows)
	chunk := liveReplayChunk{from: s.next, rows: dst[:width]}
	covered := view.point.NextOrdinal
	if s.next < covered {
		options := history.WatchScanOptions{
			Scratch: &s.scratch,
			Select: func(_ *checkpoint.BlockCursor, row checkpoint.BlockRecord) (bool, error) {
				return row.Ordinal < chunk.through(), nil
			},
		}
		if err := view.reader.ScanWatchOrdinals(ctx, s.next, min(covered, chunk.through()), options, func(row checkpoint.BlockRow) error {
			return chunk.add(row.Ordinal, row.Row)
		}); err != nil {
			return 0, err
		}
	}
	if err := view.tail.ScanAppendOrdinals(ctx, max(s.next, covered), chunk.through(), func(ordinal uint64, row store.Row) (bool, error) {
		err := chunk.add(ordinal, row)
		return ordinal+1 < chunk.through(), err
	}); err != nil {
		return 0, err
	}
	if chunk.count != len(chunk.rows) {
		return 0, errors.New("live replay is missing committed ordinals")
	}
	return chunk.count, ctx.Err()
}

func (s *retainedLive) pinReplay(ctx context.Context) (*retainedView, error) {
	view, err := s.owner.pin(ctx)
	if !errors.Is(err, checkpoint.ErrExhausted) {
		return view, err
	}
	// Captures for active queries can temporarily fill the shared pin budget.
	// Wait without a pin or write deadline until a slot opens or HTTP cancels.
	retry := time.NewTicker(10 * time.Millisecond)
	defer retry.Stop()
	for errors.Is(err, checkpoint.ErrExhausted) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-retry.C:
			view, err = s.owner.pin(ctx)
		}
	}
	return view, err
}

// A checkpoint visits rows in timestamp order within each segment. Place
// each row at its ordinal offset, shrinking the end of the window when its
// byte charge grows too large. A single large first row can always progress.
type liveReplayChunk struct {
	from  uint64
	rows  []store.Row
	seen  [liveReplayRows]bool
	count int
	bytes int
}

func (c *liveReplayChunk) through() uint64 { return c.from + uint64(len(c.rows)) }

func (c *liveReplayChunk) add(ordinal uint64, row store.Row) error {
	const rowBytes = 64 // Include row backing as well as line bytes.
	if ordinal < c.from {
		return errors.New("live replay ordinal precedes the requested range")
	}
	i := ordinal - c.from
	if i < uint64(len(c.rows)) && c.seen[i] {
		return errors.New("live replay repeated a committed ordinal")
	}
	size, limit := rowBytes+len(row.Line), liveReplayBytes
	if i == 0 {
		limit = max(limit, size)
	}
	for i < uint64(len(c.rows)) && c.bytes+size > limit {
		last := len(c.rows) - 1
		if c.seen[last] {
			c.count--
			c.bytes -= rowBytes + len(c.rows[last].Line)
			c.rows[last] = store.Row{}
		}
		c.rows = c.rows[:last]
	}
	if i >= uint64(len(c.rows)) {
		return nil
	}
	c.rows[i], c.seen[i] = row, true
	c.count++
	c.bytes += size
	return nil
}
