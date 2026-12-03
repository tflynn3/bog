package main

import (
	"context"
	"errors"
	"io"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
	"bog/internal/wal"
)

const (
	liveReplayRows  = 4096
	liveReplayBytes = 512 << 10
)

type retainedLive struct {
	owner   *retained
	queue   *wal.LiveSubscription
	next    uint64
	through uint64 // End of the gap before the rearmed queue.
	scratch history.WatchScanScratch
}

func (s *retainedLive) Close() { s.queue.Close() }

func (s *retainedLive) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	if len(dst) == 0 {
		return 0, io.ErrShortBuffer
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.next >= s.through {
		n, err := s.queue.NextBatch(ctx, dst)
		if !errors.Is(err, wal.ErrLiveOverflow) {
			s.next += uint64(n)
			return n, err
		}
		s.through, err = s.queue.Rearm(ctx, s.next)
		if err != nil {
			return 0, err
		}
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.replay-gap", "from=%d through=%d", s.next, s.through)
		}
	}
	n, err := s.replay(ctx, dst)
	s.next += uint64(n)
	if s.next == s.through {
		s.scratch = history.WatchScanScratch{}
	}
	return n, err
}

func (s *retainedLive) replay(ctx context.Context, dst []store.Row) (int, error) {
	defer trace.StartRegion(ctx, "tail.replay").End()
	width := min(s.through-s.next, uint64(len(dst)), liveReplayRows)
	chunk := liveReplayChunk{from: s.next, rows: dst[:width]}
	wait := trace.StartRegion(ctx, "tail.replay-wal-pin-wait")
	tail, err := s.queue.CaptureReplayWAL(ctx, s.next)
	wait.End()
	switch {
	case err != nil:
		return 0, err
	case tail != nil:
		err = scanLiveReplayWAL(ctx, tail, &chunk)
	default:
		err = s.scanReplayCheckpoint(ctx, &chunk)
	}
	if err == nil && chunk.count != len(chunk.rows) {
		err = errors.New("live replay is missing committed ordinals")
	}
	if err != nil {
		clear(dst[:width])
		return 0, err
	}
	return chunk.count, nil
}

func scanLiveReplayWAL(ctx context.Context, tail *wal.Capture, chunk *liveReplayChunk) (err error) {
	defer trace.StartRegion(ctx, "tail.replay-wal-pin").End()
	defer func() { err = errors.Join(err, tail.Release()) }()
	return tail.ScanAppendOrdinals(ctx, chunk.from, chunk.through(), func(ordinal uint64, row store.Row) (bool, error) {
		err := chunk.add(ordinal, row)
		return ordinal+1 < chunk.through(), err
	})
}

func (s *retainedLive) scanReplayCheckpoint(ctx context.Context, chunk *liveReplayChunk) (err error) {
	view, err := s.pinReplay(ctx)
	if err != nil {
		return err
	}
	pin := trace.StartRegion(ctx, "tail.replay-checkpoint-pin")
	defer func() {
		err = errors.Join(err, view.close())
		pin.End()
		s.owner.signalMaintenance()
	}()
	covered := view.point.NextOrdinal
	if covered <= chunk.from {
		return errors.New("live replay checkpoint has no coverage")
	}
	// Finish this delivery at the checkpoint boundary. A later batch can
	// read the WAL without holding a generation or projection pin.
	chunk.rows = chunk.rows[:min(uint64(len(chunk.rows)), covered-chunk.from)]
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-checkpoint-range", "from=%d through=%d covered=%d", chunk.from, chunk.through(), covered)
	}
	options := history.WatchScanOptions{
		Scratch: &s.scratch,
		Select: func(_ *checkpoint.BlockCursor, row checkpoint.BlockRecord) (bool, error) {
			return row.Ordinal < chunk.through(), nil
		},
	}
	return view.reader.ScanWatchOrdinals(ctx, chunk.from, chunk.through(), options, func(row checkpoint.BlockRow) error {
		return chunk.add(row.Ordinal, row.Row)
	})
}

func (s *retainedLive) pinReplay(ctx context.Context) (*retainedView, error) {
	defer trace.StartRegion(ctx, "tail.replay-pin-wait").End()
	// Checkpoint selection can hold the owner lock during durable I/O.
	// Both that wait and capture-budget retries must be cancellable.
	var retry *time.Ticker
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.owner.mu.TryLock() {
			view, err := s.owner.pinLocked(ctx)
			s.owner.mu.Unlock()
			if !errors.Is(err, checkpoint.ErrExhausted) {
				return view, err
			}
		}
		if retry == nil {
			retry = time.NewTicker(2 * time.Millisecond)
			defer retry.Stop()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-retry.C:
		}
	}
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
