package wal

import (
	"context"
	"errors"
	"io"
	"runtime/trace"

	"bog/internal/store"
)

const (
	maxLiveSubscribers = 4
	maxLiveQueueBytes  = 8 << 20
	bulkLiveQueueBytes = 2 << 20
	maxLiveDrainBytes  = 512 << 10
	// Charge backing storage and allocation overhead as well as line bytes.
	// The queue budget accommodates any individual valid ingest batch.
	liveBatchBytes = 128
	liveRowBytes   = 64
)

var (
	ErrLiveCapacity = errors.New("WAL live subscriber limit reached")
	ErrLiveOverflow = errors.New("WAL live subscriber queue full")
)

// LiveSubscription delivers the suffix published after registration, in global
// append ordinal order. It has one consumer, and Close may run concurrently.
// Call Close to release the subscriber slot.
type LiveSubscription struct {
	log    *Log
	start  uint64 // First ordinal after registration, immutable.
	replay bool

	// All fields below are protected by log.mu.
	wake       chan struct{}
	head, tail *liveBatch
	row        int
	queued     int
	inFlight   int
	overflow   bool
	catchingUp bool
	err        error
}

type liveBatch struct {
	rows     []store.Row // immutable and shared across subscribers
	first    uint64
	bytes    int // Queue charge, including the backing allocation.
	rowBytes int // Sum of drain charges for all rows.
	next     *liveBatch
}

// SubscribeLive registers at the current committed ordinal under the same lock
// that advances it. Existing rows and recovery replay never enter the queue.
func (l *Log) SubscribeLive() (*LiveSubscription, error) {
	return l.subscribeLive(false)
}

// SubscribeLiveWithReplay uses storage to catch up after queue overflow.
// The caller reads with NextReplayBatch and fills missing ranges from storage.
func (l *Log) SubscribeLiveWithReplay() (*LiveSubscription, error) {
	return l.subscribeLive(true)
}

func (l *Log) subscribeLive(replay bool) (*LiveSubscription, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.admissionError(); err != nil {
		return nil, err
	}
	if len(l.live) >= maxLiveSubscribers {
		return nil, ErrLiveCapacity
	}
	if l.live == nil {
		l.live = make(map[*LiveSubscription]struct{})
	}
	start := l.committed.nextOrdinal
	s := &LiveSubscription{log: l, start: start, replay: replay, wake: make(chan struct{}, 1)}
	l.live[s] = struct{}{}
	return s, nil
}

// StartOrdinal is the first ordinal this subscription can deliver.
func (s *LiveSubscription) StartOrdinal() uint64 { return s.start }

// LiveReplayPending reports whether a replay subscriber that overflowed has
// yet to drain to the durable frontier. This is a scheduling hint. A slow
// socket can keep it true indefinitely, so it cannot be a publication fence.
func (l *Log) LiveReplayPending() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for s := range l.live {
		if s.catchingUp {
			return true
		}
	}
	return false
}

// LiveReplaySource covers the start of a replay range. A WAL source pins
// the current suffix. A recent source borrows at most one frame of immutable
// rows that the writer already published. An empty source requires checkpoint
// replay.
type LiveReplaySource struct {
	WAL       *Capture
	Refilling bool // Appends are in flight.
	Recent    []store.Row
}

// OpenReplay selects coverage while holding the WAL publication lock. Release
// any WAL capture before delivering rows. Recent rows stay valid even if
// an append evicts the cache entry.
func (s *LiveSubscription) OpenReplay(ctx context.Context, from, through uint64) (LiveReplaySource, error) {
	l := s.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return LiveReplaySource{}, err
	}
	if s.err != nil {
		return LiveReplaySource{}, s.err
	}
	if err := l.admissionError(); err != nil {
		return LiveReplaySource{}, err
	}
	if !s.replay || l.captures == nil || from < s.start || from >= through || through > l.committed.nextOrdinal {
		return LiveReplaySource{}, errors.New("invalid WAL live replay range")
	}
	if len(l.frames) == 0 || from < l.frames[0].FirstOrdinal {
		return LiveReplaySource{Recent: l.recentRows.replay(from, through)}, nil
	}
	return LiveReplaySource{WAL: l.captureLocked(), Refilling: l.admittedAppends()+l.committing != 0}, nil
}

// NextBatch waits for at least one row, then drains into dst without waiting
// for more. dst must be nonempty. A batch fits the destination and drain byte
// limit, with the first row exempt from the byte limit to allow large records.
// The consumer must finish using and clear the rows before calling again.
// A new call releases the previous delivery's charge even if it is canceled.
func (s *LiveSubscription) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	if s.replay {
		return 0, errors.New("WAL live replay requires an append ordinal")
	}
	n, _, err := s.nextBatch(ctx, 0, dst)
	return n, err
}

// NextReplayBatch drains consecutive rows starting at next, or returns the
// exclusive end of the gap starting there. The next call starts after the
// rows delivered or replayed. Once a gap is reported, subsequent commits
// can enqueue behind it without changing the replay range.
func (s *LiveSubscription) NextReplayBatch(ctx context.Context, next uint64, dst []store.Row) (n int, through uint64, err error) {
	if !s.replay || next < s.start {
		return 0, 0, errors.New("invalid WAL live replay position")
	}
	return s.nextBatch(ctx, next, dst)
}

func (s *LiveSubscription) nextBatch(ctx context.Context, next uint64, dst []store.Row) (int, uint64, error) {
	if len(dst) == 0 {
		return 0, 0, io.ErrShortBuffer
	}
	s.log.mu.Lock()
	s.inFlight = 0
	for {
		if err := ctx.Err(); err != nil {
			s.log.mu.Unlock()
			return 0, 0, err
		}
		if s.err != nil {
			s.log.mu.Unlock()
			return 0, 0, s.err
		}
		if s.replay {
			boundary := s.log.committed.nextOrdinal
			if s.head != nil {
				boundary = s.head.first + uint64(s.row)
			} else if next <= boundary {
				// Seal the gap at the durable frontier while holding the
				// publication lock. Subsequent commits can queue behind it
				// while the consumer replays this fixed range.
				s.overflow = false
				if next == boundary {
					s.catchingUp = false
				}
			}
			if next != boundary {
				s.log.mu.Unlock()
				if next < boundary {
					return 0, boundary, nil
				}
				return 0, 0, errors.New("WAL live replay skipped queued ordinals")
			}
		} else if s.overflow {
			s.log.mu.Unlock()
			return 0, 0, ErrLiveOverflow
		}
		if s.head != nil {
			drain := trace.StartRegion(ctx, "tail.queue-drain")
			first, start := s.head, s.row
			n := s.drain(len(dst))
			s.log.mu.Unlock()
			drain.End()
			// Only links inside the selected range are immutable. The writer
			// can extend the last batch's next link after we release mu.
			for copied := 0; ; {
				copied += copy(dst[copied:n], first.rows[start:])
				if copied == n {
					break
				}
				first, start = first.next, 0
			}
			if s.replay && trace.IsEnabled() {
				trace.Logf(ctx, "tail.queued-range", "from=%d through=%d", next, next+uint64(n))
			}
			return n, 0, nil
		}
		s.log.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		case <-s.wake:
		}
		s.log.mu.Lock()
	}
}

// drain selects a prefix under Log.mu. A partial head stays fully charged
// while it shares backing with the current delivery.
func (s *LiveSubscription) drain(limit int) int {
	n, bytes := 0, 0
	for n < limit && s.head != nil {
		batch := s.head
		start := s.row
		rows := batch.rows[start:]
		take := len(rows)
		if start == 0 && take <= limit-n && batch.rowBytes <= maxLiveDrainBytes-bytes {
			// Whole batches are common during refill. Use the charge from
			// preparation to avoid walking every line under the commit lock.
			bytes += batch.rowBytes
		} else {
			take = 0
			for _, row := range rows[:min(len(rows), limit-n)] {
				size := liveRowBytes + len(row.Line)
				if n+take != 0 && size > maxLiveDrainBytes-bytes {
					break
				}
				bytes += size
				take++
			}
		}
		n += take
		if take != len(rows) {
			s.row += take
			break
		}
		s.row = 0
		s.queued -= batch.bytes
		s.inFlight += batch.bytes
		s.head = batch.next
		if s.head == nil {
			s.tail = nil
		}
	}
	return n
}

func (s *LiveSubscription) Close() {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	s.end(io.EOF)
	s.inFlight = 0
	delete(s.log.live, s)
}

func (s *LiveSubscription) end(err error) {
	if s.err != nil {
		return
	}
	s.err = err
	s.head, s.tail = nil, nil
	s.row, s.queued = 0, 0
	s.catchingUp = false
	close(s.wake)
}

func (s *LiveSubscription) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// publishLive runs under mu, after durable commit and ordinal publication.
// Preparation already owns the canonical rows and computes their charges.
// Publication only links batches and signals waiters.
func (l *Log) publishLive(group []*appendRequest) {
	if len(l.live) == 0 {
		return
	}
	first := l.committed.nextOrdinal
	for _, req := range group {
		first -= uint64(len(req.rows))
	}
	for _, req := range group {
		if req.traceContext != nil && trace.IsEnabled() {
			trace.Logf(req.traceContext, "wal.live-published", "from=%d through=%d", first, first+uint64(len(req.rows)))
		}
		size := req.liveBytes
		for s := range l.live {
			if s.err != nil || s.overflow {
				// Keep one contiguous gap on disk until the consumer drains
				// the queued prefix and takes the gap's exclusive end.
				continue
			}
			queueLimit := maxLiveQueueBytes
			if s.replay && l.bulkCommit {
				// Wide groups already leave verified records on disk.
				// Keep their decoded backlog small while new bodies refill
				// so tail delivery does not retain a second wave of rows.
				queueLimit = min(maxLiveQueueBytes, max(bulkLiveQueueBytes, size))
			}
			if size > queueLimit-s.queued-s.inFlight {
				if trace.IsEnabled() {
					trace.Logf(context.Background(), "wal.live-overflow", "first-missed=%d committed=%d queued=%d in-flight=%d incoming=%d",
						first, l.committed.nextOrdinal, s.queued, s.inFlight, size)
				}
				s.overflow = true
				s.catchingUp = s.replay
				if !s.replay {
					s.head, s.tail = nil, nil
					s.row, s.queued = 0, 0
				}
				s.notify()
				continue
			}
			node := &liveBatch{
				rows: req.rows, first: first, bytes: size, rowBytes: size - liveBackingBytes(req.payload),
			}
			if s.tail == nil {
				s.head = node
			} else {
				s.tail.next = node
			}
			s.tail = node
			s.queued += size
			if s.head == node {
				s.notify()
			}
		}
		first += uint64(len(req.rows))
	}
	if trace.IsEnabled() {
		for s := range l.live {
			if s.err == nil && !s.overflow {
				trace.Logf(context.Background(), "wal.live-queue", "committed=%d queued=%d in-flight=%d", l.committed.nextOrdinal, s.queued, s.inFlight)
			}
		}
	}
}

func (l *Log) closeLive(err error) {
	for s := range l.live {
		s.end(err)
	}
	l.live = nil
}
