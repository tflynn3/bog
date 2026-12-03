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
	enqueued   uint64 // First ordinal beyond the contiguous queued prefix.
	err        error
}

type liveBatch struct {
	rows  []store.Row // immutable and shared across subscribers
	bytes int
	next  *liveBatch
}

// SubscribeLive registers at the current committed ordinal under the same lock
// that advances it. Existing rows and recovery replay never enter the queue.
func (l *Log) SubscribeLive() (*LiveSubscription, error) {
	return l.subscribeLive(false)
}

// SubscribeLiveWithReplay preserves queued rows on overflow. After draining
// them, the caller can rearm the queue and replay the gap from storage.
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
	s := &LiveSubscription{log: l, start: start, replay: replay, enqueued: start, wake: make(chan struct{}, 1)}
	l.live[s] = struct{}{}
	return s, nil
}

// StartOrdinal is the first ordinal this subscription can deliver.
func (s *LiveSubscription) StartOrdinal() uint64 { return s.start }

// Rearm switches a drained overflowed subscription back to delivery from
// the current committed end. The caller must replay [next, end) before
// consuming the rearmed queue. Any concurrent commit belongs to exactly one
// of those ranges.
func (s *LiveSubscription) Rearm(ctx context.Context, next uint64) (uint64, error) {
	l := s.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.err != nil {
		return 0, s.err
	}
	if err := l.admissionError(); err != nil {
		return 0, err
	}
	if !s.replay || !s.overflow || s.head != nil || s.inFlight != 0 || next != s.enqueued {
		return 0, errors.New("invalid WAL live rearm")
	}
	s.overflow = false
	s.enqueued = l.committed.nextOrdinal
	return s.enqueued, nil
}

// CaptureReplayWAL returns a pin over the live suffix if it still covers
// from. A nil capture means from has moved into the checkpoint. The caller
// releases the pin before handing rows to the network.
func (s *LiveSubscription) CaptureReplayWAL(ctx context.Context, from uint64) (*Capture, error) {
	l := s.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.err != nil {
		return nil, s.err
	}
	if err := l.admissionError(); err != nil {
		return nil, err
	}
	if l.captures == nil || from >= l.committed.nextOrdinal {
		return nil, errors.New("invalid WAL live replay range")
	}
	if len(l.frames) == 0 || from < l.frames[0].FirstOrdinal {
		return nil, nil
	}
	return l.captureLocked(), nil
}

// NextBatch waits for at least one row, then drains into dst without waiting
// for more. dst must be nonempty. A batch fits the destination and drain byte
// limit, with the first row exempt from the byte limit to allow large records.
// The consumer must finish using and clear the rows before calling again.
// A new call releases the previous delivery's charge even if it is canceled.
func (s *LiveSubscription) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	if len(dst) == 0 {
		return 0, io.ErrShortBuffer
	}
	s.log.mu.Lock()
	s.inFlight = 0
	for {
		if err := ctx.Err(); err != nil {
			s.log.mu.Unlock()
			return 0, err
		}
		if s.err != nil {
			s.log.mu.Unlock()
			return 0, s.err
		}
		if s.overflow && s.head == nil {
			s.log.mu.Unlock()
			return 0, ErrLiveOverflow
		}
		if s.head != nil {
			n, bytes := 0, 0
			for n < len(dst) && s.head != nil {
				batch := s.head
				row := batch.rows[s.row]
				size := liveRowBytes + len(row.Line)
				if n != 0 && size > maxLiveDrainBytes-bytes {
					break
				}
				dst[n] = row
				n++
				bytes += size
				s.row++
				if s.row == len(batch.rows) {
					s.row = 0
					// A partial head stays fully charged while its backing
					// storage is shared between this delivery and the queue.
					s.queued -= batch.bytes
					s.inFlight += batch.bytes
					s.head = batch.next
					if s.head == nil {
						s.tail = nil
					}
				}
			}
			s.log.mu.Unlock()
			return n, nil
		}
		s.log.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-s.wake:
		}
		s.log.mu.Lock()
	}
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
	for _, req := range group {
		size := req.liveBytes
		for s := range l.live {
			if s.err != nil || s.overflow {
				continue
			}
			if size > maxLiveQueueBytes-s.queued-s.inFlight {
				if trace.IsEnabled() {
					trace.Logf(context.Background(), "wal.live-overflow", "first-missed=%d committed=%d queued=%d in-flight=%d incoming=%d",
						s.enqueued, l.committed.nextOrdinal, s.queued, s.inFlight, size)
				}
				s.overflow = true
				if !s.replay {
					s.head, s.tail = nil, nil
					s.row, s.queued = 0, 0
				}
				s.notify()
				continue
			}
			node := &liveBatch{rows: req.rows, bytes: size}
			if s.tail == nil {
				s.head = node
			} else {
				s.tail.next = node
			}
			s.tail = node
			s.queued += size
			s.enqueued += uint64(len(req.rows))
			if s.head == node {
				s.notify()
			}
		}
	}
	if trace.IsEnabled() {
		for s := range l.live {
			if s.err == nil && !s.overflow {
				trace.Logf(context.Background(), "wal.live-queue", "queued=%d in-flight=%d", s.queued, s.inFlight)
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
