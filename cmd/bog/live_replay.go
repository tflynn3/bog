package main

import (
	"context"
	"errors"
	"io"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

const (
	liveReplayBytes = 512 << 10
	liveRowCharge   = 64

	// An archive block is normally 2 MiB decoded. Stage its append-order
	// prefix once, then drain it in smaller deliveries without a pin.
	liveReplayWindowRows  = 16 << 10
	liveReplayWindowBytes = 3 << 20
)

type retainedLive struct {
	owner   *retained
	queue   *wal.LiveSubscription
	next    uint64
	through uint64 // Exclusive end of the current gap.

	queueRows  []store.Row
	queued     []store.Row
	walScratch wal.LiveReplayScratch
	walCompact bool

	historyScratch history.WatchScanScratch
	checkpointRows []store.Row
	checkpointSeen []bool
	staged         []store.Row // Borrowed from checkpointRows.
	recent         []store.Row // Immutable rows borrowed from the WAL cache.
}

func (s *retainedLive) Close() { s.queue.Close() }

func (s *retainedLive) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	n, bytes := 0, 0
	return s.visitBatch(ctx, len(dst), false, func(row store.Row, _ []byte) (bool, error) {
		size := liveRowCharge + len(row.Line)
		if n != 0 && size > liveReplayBytes-bytes {
			return false, nil
		}
		dst[n] = row
		n++
		bytes += size
		return true, nil
	})
}

func (s *retainedLive) VisitLiveBatch(ctx context.Context, limit int, visit httpapi.LiveBatchVisitor) (int, error) {
	return s.visitBatch(ctx, limit, true, visit)
}

func (s *retainedLive) visitBatch(ctx context.Context, limit int, compact bool, visit httpapi.LiveBatchVisitor) (int, error) {
	if limit <= 0 {
		return 0, io.ErrShortBuffer
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if trace.IsEnabled() && s.next == s.queue.StartOrdinal() {
		trace.Logf(ctx, "tail.start", "ordinal=%d", s.next)
	}
	if len(s.queued) == 0 && s.next == s.through {
		if cap(s.queueRows) < limit {
			s.queueRows = make([]store.Row, limit)
		}
		n, through, err := s.queue.NextReplayBatch(ctx, s.next, s.queueRows[:limit])
		if err != nil {
			return 0, err
		}
		if n != 0 {
			s.queued = s.queueRows[:n]
		} else {
			s.through = through
			if trace.IsEnabled() {
				trace.Logf(ctx, "tail.replay-gap", "from=%d through=%d", s.next, s.through)
			}
		}
	}
	if len(s.queued) != 0 {
		n, err := visitLiveRows(ctx, s.queued, limit, visit)
		clear(s.queued[:n])
		s.queued = s.queued[n:]
		s.next += uint64(n)
		s.through = s.next
		return n, err
	}
	n, err := s.replay(ctx, limit, compact, visit)
	if n != 0 && trace.IsEnabled() {
		trace.Logf(ctx, "tail.replayed-range", "from=%d through=%d", s.next, s.next+uint64(n))
	}
	s.next += uint64(n)
	if s.next == s.through {
		s.walScratch = wal.LiveReplayScratch{}
		s.historyScratch = history.WatchScanScratch{}
		s.checkpointRows, s.checkpointSeen, s.staged = nil, nil, nil
	}
	return n, err
}

func visitLiveRows(ctx context.Context, rows []store.Row, limit int, visit httpapi.LiveBatchVisitor) (int, error) {
	rows = rows[:min(limit, len(rows))]
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		accepted, err := visit(row, nil)
		if !accepted || err != nil {
			return i, err
		}
	}
	return len(rows), nil
}

func (s *retainedLive) replay(ctx context.Context, limit int, compact bool, visit httpapi.LiveBatchVisitor) (int, error) {
	defer trace.StartRegion(ctx, "tail.replay").End()
	if len(s.staged) == 0 && len(s.recent) == 0 {
		n, err := s.scanReplayWAL(ctx, limit, compact, visit)
		if err != nil || n != 0 {
			return n, err
		}
		if len(s.recent) == 0 {
			if err := s.stageReplayCheckpoint(ctx); err != nil {
				return 0, err
			}
		}
	}
	if len(s.recent) != 0 {
		n, err := visitLiveRows(ctx, s.recent, limit, visit)
		s.recent = s.recent[n:]
		if len(s.recent) == 0 {
			s.recent = nil
		}
		return n, err
	}
	n, err := visitLiveRows(ctx, s.staged, limit, visit)
	clear(s.staged[:n])
	s.staged = s.staged[n:]
	return n, err
}

func (s *retainedLive) scanReplayWAL(ctx context.Context, limit int, compact bool, visit httpapi.LiveBatchVisitor) (n int, err error) {
	if s.walCompact != compact {
		s.walScratch = wal.LiveReplayScratch{}
		s.walCompact = compact
	}
	end := s.next + min(s.through-s.next, uint64(limit))
	full := false
	appendRecord := func(_ uint64, record wal.LiveReplayRecord) (bool, error) {
		accepted, err := visit(record.Row, record.JSON)
		full = !accepted
		if full && n == 0 && err == nil {
			return false, io.ErrNoProgress
		}
		if accepted && err == nil {
			n++
		}
		return accepted, err
	}
	if err := s.walScratch.ScanCachedRecords(ctx, s.next, end, compact, appendRecord); err != nil {
		return n, err
	}
	from := s.next + uint64(n)
	if full || from == end {
		return n, nil
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-wal-window", "from=%d through=%d", from, end)
	}
	wait := trace.StartRegion(ctx, "tail.replay-wal-pin-wait")
	source, err := s.queue.OpenReplay(ctx, from, s.through)
	wait.End()
	if err != nil {
		return n, err
	}
	if source.WAL == nil {
		s.walScratch = wal.LiveReplayScratch{}
		s.recent = source.Recent
		if len(s.recent) != 0 && trace.IsEnabled() {
			trace.Logf(ctx, "tail.replay-recent-window", "from=%d through=%d", from, from+uint64(len(s.recent)))
		}
		return n, nil
	}
	pin := trace.StartRegion(ctx, "tail.replay-wal-pin")
	stageErr := s.walScratch.Stage(ctx, source.WAL, from, s.through, source.Refilling)
	release := trace.StartRegion(ctx, "tail.replay-wal-release")
	err = errors.Join(stageErr, source.WAL.Release())
	release.End()
	pin.End()
	if err != nil {
		return n, err
	}
	// Encoding and any subsequent delivery run on detached verified bytes.
	// Unconsumed frames remain readable after the WAL is replaced.
	err = s.walScratch.ScanCachedRecords(ctx, from, end, compact, appendRecord)
	return n, err
}

func (s *retainedLive) stageReplayCheckpoint(ctx context.Context) (err error) {
	through := s.next + min(s.through-s.next, liveReplayWindowRows)
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-checkpoint-window", "from=%d through=%d", s.next, through)
	}
	reader, err := s.pinReplay(ctx)
	if err != nil {
		return err
	}
	pin := trace.StartRegion(ctx, "tail.replay-checkpoint-pin")
	defer func() {
		release := trace.StartRegion(ctx, "tail.replay-checkpoint-release")
		releaseErr := reader.Close()
		release.End()
		err = errors.Join(err, releaseErr)
		if err != nil {
			clear(s.staged)
			s.staged = nil
		}
		pin.End()
		s.owner.signalPinRelease()
	}()
	end, remote, err := reader.LiveOrdinalEnd(s.next, through)
	if err != nil {
		return err
	}
	width := int(end - s.next)
	if cap(s.checkpointRows) < width {
		s.checkpointRows = make([]store.Row, width)
		s.checkpointSeen = make([]bool, width)
	}
	rows, seen := s.checkpointRows[:width], s.checkpointSeen[:width]
	clear(seen)
	chunk := liveReplayChunk{from: s.next, rows: rows, seen: seen}
	options := history.WatchScanOptions{
		Scratch: &s.historyScratch,
		Select: func(_ *checkpoint.BlockCursor, row checkpoint.BlockRecord) (bool, error) {
			return row.Ordinal < chunk.through(), nil
		},
	}
	var stats history.LiveScanStats
	if trace.IsEnabled() {
		options.LiveStats = &stats
	}
	add := func(row checkpoint.BlockRow) error {
		return chunk.add(row.Ordinal, row.Row)
	}
	if remote {
		err = reader.ScanRemoteLiveOrdinals(ctx, s.next, end, options, func(row checkpoint.BlockRow) (bool, error) {
			err := add(row)
			return chunk.count == len(chunk.rows), err
		})
	} else {
		err = reader.ScanWatchOrdinals(ctx, s.next, end, options, add)
	}
	if options.LiveStats != nil {
		trace.Logf(ctx, "tail.replay-checkpoint-bytes", "from=%d through=%d decoded=%d copied=%d emitted=%d",
			s.next, chunk.through(), stats.DecodedBytes, stats.CopiedBytes, chunk.count)
	}
	if err != nil {
		clear(rows)
		return err
	}
	if chunk.count != len(chunk.rows) {
		clear(rows)
		return errors.New("live replay checkpoint is missing committed ordinals")
	}
	s.staged = chunk.rows
	return nil
}

func (s *retainedLive) pinReplay(ctx context.Context) (*history.Reader, error) {
	defer trace.StartRegion(ctx, "tail.replay-pin-wait").End()
	// A checkpoint that already covers the first missing ordinal is enough.
	// LiveOrdinalEnd bounds the window to this pin's coverage. Let replay use
	// it even while the owner pairs the next WAL boundary with its successor.
	reader, err := s.owner.catalog.AcquireCurrentUntil(ctx, time.Time{})
	if err == nil {
		if s.next < reader.Generation().Boundary.NextOrdinal {
			return reader, nil
		}
		if err := reader.Close(); err != nil {
			return nil, err
		}
		s.owner.signalPinRelease()
	} else if !errors.Is(err, checkpoint.ErrExhausted) {
		return nil, err
	}
	// The WAL may have closed a gap just before catalog installation. Pair
	// with selection in that case, without waiting past the replay deadline.
	var retry *time.Ticker
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.owner.mu.TryLock() {
			reader, err := s.owner.catalog.AcquireCurrentUntil(ctx, time.Time{})
			s.owner.mu.Unlock()
			if !errors.Is(err, checkpoint.ErrExhausted) {
				return reader, err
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
	seen  []bool
	count int
	bytes int
}

func (c *liveReplayChunk) through() uint64 { return c.from + uint64(len(c.rows)) }

func (c *liveReplayChunk) add(ordinal uint64, row store.Row) error {
	if ordinal < c.from {
		return errors.New("live replay ordinal precedes the requested range")
	}
	i := ordinal - c.from
	if i < uint64(len(c.rows)) && c.seen[i] {
		return errors.New("live replay repeated a committed ordinal")
	}
	size, limit := liveRowCharge+len(row.Line), liveReplayWindowBytes
	if i == 0 {
		limit = max(limit, size)
	}
	for i < uint64(len(c.rows)) && c.bytes+size > limit {
		last := len(c.rows) - 1
		if c.seen[last] {
			c.count--
			c.bytes -= liveRowCharge + len(c.rows[last].Line)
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
