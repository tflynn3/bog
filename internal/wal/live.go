package wal

import (
	"context"
	"errors"
	"io"
	"strings"

	"bog/internal/store"
)

const (
	maxLiveSubscribers = 4
	maxLiveQueueBytes  = 8 << 20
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
// append ordinal order. It has one Next consumer, and Close may run concurrently.
// Overflow terminates delivery and discards queued rows. Call Close to release
// the slot even after Next returns an error.
type LiveSubscription struct {
	log *Log

	// All fields below are protected by log.mu.
	wake       chan struct{}
	head, tail *liveBatch
	row        int
	bytes      int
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
	s := &LiveSubscription{log: l, wake: make(chan struct{}, 1)}
	l.live[s] = struct{}{}
	return s, nil
}

// Next waits for the next row, cancellation, or termination. Cancellation of
// the call leaves the subscription open. Close returns io.EOF to Next.
func (s *LiveSubscription) Next(ctx context.Context) (store.Row, error) {
	for {
		s.log.mu.Lock()
		if err := ctx.Err(); err != nil {
			s.log.mu.Unlock()
			return store.Row{}, err
		}
		if s.err != nil {
			s.log.mu.Unlock()
			return store.Row{}, s.err
		}
		if batch := s.head; batch != nil {
			row := batch.rows[s.row]
			s.row++
			if s.row == len(batch.rows) {
				s.row = 0
				s.bytes -= batch.bytes
				s.head = batch.next
				if s.head == nil {
					s.tail = nil
				}
			}
			s.log.mu.Unlock()
			return row, nil
		}
		s.log.mu.Unlock()
		select {
		case <-ctx.Done():
			return store.Row{}, ctx.Err()
		case <-s.wake:
		}
	}
}

func (s *LiveSubscription) Close() {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	s.end(io.EOF)
	delete(s.log.live, s)
}

func (s *LiveSubscription) end(err error) {
	if s.err != nil {
		return
	}
	s.err = err
	s.head, s.tail = nil, nil
	s.row, s.bytes = 0, 0
	close(s.wake)
}

// publishLive runs under mu, after durable commit and ordinal publication.
// It only copies and links queued rows and signals waiters without blocking.
func (l *Log) publishLive(group []*appendRequest) {
	if len(l.live) == 0 {
		return
	}
	for _, req := range group {
		size := liveBatchBytes + liveRowBytes*len(req.rows)
		for _, row := range req.rows {
			size += len(row.Line)
		}
		var rows []store.Row
		for s := range l.live {
			if s.err != nil {
				continue
			}
			if size > maxLiveQueueBytes-s.bytes {
				s.end(ErrLiveOverflow)
				continue
			}
			if rows == nil {
				rows = make([]store.Row, len(req.rows))
				for i, row := range req.rows {
					// Append callers may reuse their slice and pass strings
					// backed by larger buffers. Own just the published text.
					rows[i] = store.Row{TS: row.TS.UTC(), Line: strings.Clone(row.Line)}
				}
			}
			node := &liveBatch{rows: rows, bytes: size}
			if s.tail == nil {
				s.head = node
			} else {
				s.tail.next = node
			}
			s.tail = node
			s.bytes += size
			select {
			case s.wake <- struct{}{}:
			default:
			}
		}
		if rows == nil { // All subscribers have terminated.
			return
		}
	}
}

func (l *Log) closeLive(err error) {
	for s := range l.live {
		s.end(err)
	}
	l.live = nil
}
