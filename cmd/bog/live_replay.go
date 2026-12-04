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
	liveReplayBytes = 512 << 10
	liveRowCharge   = 64

	// An archive block is normally 2 MiB decoded. Stage its append-order
	// prefix once, then drain it in smaller deliveries without a pin.
	liveReplayWindowRows  = 16 << 10
	liveReplayWindowBytes = 3 << 20

	// WAL replay can resume a verified frame in its own scratch. A
	// smaller staging window leaves more memory for concurrent ingest.
	liveWALReplayRows  = 4 << 10
	liveWALReplayBytes = 1 << 20
)

type retainedLive struct {
	owner   *retained
	queue   *wal.LiveSubscription
	next    uint64
	through uint64 // Exclusive end of the current gap.

	walScratch     wal.LiveReplayScratch
	walRows        []wal.LiveReplayRecord
	walStaged      []wal.LiveReplayRecord
	walWire        []byte
	historyScratch history.WatchScanScratch
	checkpointRows []store.Row
	checkpointSeen []bool
	staged         []store.Row // Borrowed from checkpointRows.
}

func (s *retainedLive) Close() { s.queue.Close() }

func (s *retainedLive) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	return s.nextBatch(ctx, dst, nil)
}

// NextBatchWithJSON lends detached WAL records until the next call, under
// the same lifetime as decoded rows.
func (s *retainedLive) NextBatchWithJSON(ctx context.Context, dst []store.Row, records [][]byte) (int, error) {
	if len(records) != len(dst) {
		return 0, io.ErrShortBuffer
	}
	clear(records)
	return s.nextBatch(ctx, dst, records)
}

func (s *retainedLive) nextBatch(ctx context.Context, dst []store.Row, records [][]byte) (int, error) {
	if len(dst) == 0 {
		return 0, io.ErrShortBuffer
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if trace.IsEnabled() && s.next == s.queue.StartOrdinal() {
		trace.Logf(ctx, "tail.start", "ordinal=%d", s.next)
	}
	if s.next == s.through {
		n, through, err := s.queue.NextReplayBatch(ctx, s.next, dst)
		if err != nil {
			return 0, err
		}
		if n != 0 {
			s.next += uint64(n)
			s.through = s.next
			return n, nil
		}
		s.through = through
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.replay-gap", "from=%d through=%d", s.next, s.through)
		}
	}
	n, err := s.replay(ctx, dst, records)
	if n != 0 && trace.IsEnabled() {
		trace.Logf(ctx, "tail.replayed-range", "from=%d through=%d", s.next, s.next+uint64(n))
	}
	s.next += uint64(n)
	if s.next == s.through {
		s.walScratch = wal.LiveReplayScratch{}
		s.walStaged = nil
		s.walWire = nil
		s.historyScratch = history.WatchScanScratch{}
		s.checkpointRows, s.checkpointSeen, s.staged = nil, nil, nil
	}
	return n, err
}

func (s *retainedLive) replay(ctx context.Context, dst []store.Row, records [][]byte) (int, error) {
	defer trace.StartRegion(ctx, "tail.replay").End()
	if len(s.staged) == 0 && len(s.walStaged) == 0 {
		if err := s.stageReplayWAL(ctx, records != nil); err != nil {
			return 0, err
		}
		if len(s.walStaged) == 0 {
			s.walScratch = wal.LiveReplayScratch{}
			if err := s.stageReplayCheckpoint(ctx); err != nil {
				return 0, err
			}
		}
	}
	if len(s.walStaged) != 0 {
		n, bytes := 0, 0
		for _, record := range s.walStaged[:min(len(dst), len(s.walStaged))] {
			size := liveRowCharge + len(record.Row.Line)
			if len(record.JSON) != 0 {
				// The staging window has already charged the record's
				// metadata and backing. Here bound the actual SSE bytes
				// so prepared JSON can fill the transport buffer.
				size = len(record.JSON) + len("data: \n\n")
			}
			if n != 0 && size > liveReplayBytes-bytes {
				break
			}
			dst[n] = record.Row
			if len(record.JSON) != 0 {
				if records == nil {
					return 0, errors.New("live replay switched away from JSON delivery mid-gap")
				}
				records[n] = record.JSON
			}
			n++
			bytes += size
		}
		clear(s.walStaged[:n])
		s.walStaged = s.walStaged[n:]
		return n, nil
	}
	n, bytes := 0, 0
	for _, row := range s.staged[:min(len(dst), len(s.staged))] {
		size := liveRowCharge + len(row.Line)
		if n != 0 && size > liveReplayBytes-bytes {
			break
		}
		n++
		bytes += size
	}
	copy(dst, s.staged[:n])
	clear(s.staged[:n])
	s.staged = s.staged[n:]
	return n, nil
}

func liveReplayRecordBytes(record wal.LiveReplayRecord) int {
	return liveRowCharge + len(record.Row.Line) + len(record.JSON)
}

func (s *retainedLive) stageReplayWAL(ctx context.Context, compact bool) (err error) {
	windowRows, windowBytes := liveReplayWindowRows, liveReplayWindowBytes
	if s.owner.wal.AppendPending() {
		windowRows, windowBytes = liveWALReplayRows, liveWALReplayBytes
	}
	width := min(s.through-s.next, uint64(windowRows))
	if uint64(cap(s.walRows)) < width {
		s.walRows = make([]wal.LiveReplayRecord, 0, width)
	}
	// Previous deliveries cleared the old row slots, so keeping this
	// allocation between gaps does not keep their line text alive.
	rows := s.walRows[:0]
	wire := s.walWire[:0]
	if cap(wire) < windowBytes {
		wire = nil
	}
	defer func() {
		if err != nil {
			clear(rows)
			rows = rows[:0]
		}
		s.walRows, s.walStaged = rows, rows
		s.walWire = wire[:0]
	}()
	end := s.next + width
	bytes, full := 0, false
	visit := func(_ uint64, record wal.LiveReplayRecord) (bool, error) {
		size := liveReplayRecordBytes(record)
		if len(rows) != 0 && size > windowBytes-bytes {
			full = true
			return false, nil
		}
		if len(record.JSON) != 0 {
			// Copy into one bounded delivery arena. The verified frame
			// buffers can be reused while earlier records are staged.
			if wire == nil {
				wire = make([]byte, 0, windowBytes)
			}
			start := len(wire)
			wire = append(wire, record.JSON...)
			record.JSON = wire[start:len(wire):len(wire)]
		}
		rows = append(rows, record)
		bytes += size
		return true, nil
	}
	if err := s.walScratch.ScanCachedRecords(ctx, s.next, end, compact, visit); err != nil {
		return err
	}
	from := s.next + uint64(len(rows))
	if full || from == end || bytes >= windowBytes {
		return nil
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-wal-window", "from=%d through=%d", from, end)
	}
	wait := trace.StartRegion(ctx, "tail.replay-wal-pin-wait")
	tail, err := s.queue.CaptureReplayWAL(ctx, from)
	wait.End()
	if err != nil || tail == nil {
		return err
	}
	defer trace.StartRegion(ctx, "tail.replay-wal-pin").End()
	defer func() {
		release := trace.StartRegion(ctx, "tail.replay-wal-release")
		err = errors.Join(err, tail.Release())
		release.End()
	}()
	return s.walScratch.ScanRecords(ctx, tail, from, end, compact, visit)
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
		s.owner.signalMaintenance()
	}()
	end, err := reader.LiveOrdinalEnd(s.next, through)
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
	err = reader.ScanWatchOrdinals(ctx, s.next, end, options, func(row checkpoint.BlockRow) error {
		return chunk.add(row.Ordinal, row.Row)
	})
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
	// Selection updates the WAL boundary and catalog together under owner.mu.
	// Acquire just the immutable checkpoint needed for this replay window.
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
