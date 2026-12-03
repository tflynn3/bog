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
	maxLiveDrainBytes  = 128 << 10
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
// Overflow discards queued rows. Call Close to release the subscriber slot.
type LiveSubscription struct {
	log   *Log
	start uint64 // First ordinal after registration, immutable.

	// All fields below are protected by log.mu.
	wake       chan struct{}
	head, tail *liveBatch
	row        int
	queued     int
	inFlight   int
	overflow   bool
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
	s := &LiveSubscription{log: l, start: l.committed.nextOrdinal, wake: make(chan struct{}, 1)}
	l.live[s] = struct{}{}
	return s, nil
}

// StartOrdinal is the first ordinal this subscription can deliver.
func (s *LiveSubscription) StartOrdinal() uint64 { return s.start }

// Resume rearms an overflowed queue once the consumer has replayed through
// the latest publication. next is the first ordinal still owed to the client.
// A false result means more committed rows need replay.
// Holding the publication lock across the check and rearm ensures that any
// commit is either in the replay range or in the rearmed queue.
func (s *LiveSubscription) Resume(next uint64) (bool, error) {
	l := s.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	if err := l.admissionError(); err != nil {
		return false, err
	}
	if !s.overflow || next < s.start || next > l.committed.nextOrdinal {
		return false, errors.New("invalid WAL live resume")
	}
	if next < l.committed.nextOrdinal {
		return false, nil
	}
	s.overflow = false
	s.inFlight = 0
	return true, nil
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
		if s.overflow {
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
					trace.Logf(context.Background(), "wal.live-overflow", "queued=%d in-flight=%d incoming=%d", s.queued, s.inFlight, size)
				}
				s.overflow = true
				s.head, s.tail = nil, nil
				s.row, s.queued = 0, 0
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
