package wal

import (
	"context"
	"errors"
	"os"
	"runtime/trace"
	"time"

	"bog/internal/store"
)

const (
	maxGroup     = 16
	groupWindow  = 400 * time.Microsecond
	refillWindow = 6 * time.Millisecond
	refillQuiet  = time.Millisecond
	writerIdle   = 5 * time.Millisecond
)

type appendRequest struct {
	preparedBatch
	indexes chan batchIndexes
	done    chan error
}

type batchIndexes struct {
	batch preparedBatch
	err   error
}

func (r *appendRequest) waitIndexes() error {
	if r.indexes == nil {
		return nil
	}
	result := <-r.indexes
	r.indexes = nil
	if result.err == nil {
		r.frame.search = result.batch.frame.search
		r.frame.requests = result.batch.frame.requests
		r.frame.eventIPs = result.batch.frame.eventIPs
		r.frame.eventRowBytes = result.batch.frame.eventRowBytes
		r.options = result.batch.options
		r.postings = result.batch.postings
	}
	return result.err
}

func (r *appendRequest) release() {
	// A refusal can precede index preparation. Join before releasing its
	// scratch, even when the indexes won't be published.
	_ = r.waitIndexes()
	r.preparedBatch.release()
}

// Append waits for admission and for its entire batch to become durable and visible.
// Callers must keep payload and rows unmodified until Append returns.
func (l *Log) Append(payload []byte, rows []store.Row) error {
	opts, err := l.beginPreparation()
	if err != nil {
		return err
	}
	region := trace.StartRegion(context.Background(), "wal.prepare")
	batch, err := l.prepareBatch(payload, rows, opts)
	region.End()
	return l.finishPreparation(batch, err)
}

// AppendValidated waits for durable publication of an already validated batch.
func (l *Log) AppendValidated(batch store.ValidatedBatch) error {
	opts, err := l.beginPreparation()
	if err != nil {
		return err
	}
	region := trace.StartRegion(context.Background(), "wal.prepare")
	prepared, err := prepareValidatedFrames(batch, opts)
	deferIndexes := opts.contended && prepared.frame.End >= 64<<10
	if err == nil && !deferIndexes {
		prepared, err = prepareBatchIndexes(prepared)
	}
	region.End()
	return l.finishPreparationWithIndexes(prepared, err, deferIndexes)
}

// Reserve one slot before constructing artifacts. The owner has at most
// maxGroup prepared or preparing requests behind a group of at most maxGroup.
func (l *Log) beginPreparation() (prepareOptions, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.initCond()
	for l.preparing+len(l.queue) >= maxGroup && l.admissionError() == nil {
		l.cond.Wait()
	}
	if err := l.admissionError(); err != nil {
		return prepareOptions{}, err
	}
	if !l.running && l.preparing == 0 && time.Since(l.lastGroup) >= writerIdle {
		l.appendPeak = 0
		l.lastSize = 0
	}
	l.preparing++
	l.appendPeak = max(l.appendPeak, l.preparing+len(l.queue)+l.committing)
	return l.prepareOptions(), nil
}

func (l *Log) finishPreparation(batch preparedBatch, err error) error {
	return l.finishPreparationWithIndexes(batch, err, false)
}

func (l *Log) finishPreparationWithIndexes(batch preparedBatch, err error, deferIndexes bool) error {
	l.mu.Lock()
	l.preparing--
	if err == nil {
		err = l.admissionError()
	}
	if err != nil {
		batch.release()
		l.cond.Broadcast()
		l.wakeGroup()
		l.mu.Unlock()
		return err
	}
	req := &appendRequest{preparedBatch: batch, done: make(chan error, 1)}
	var indexes chan batchIndexes
	if deferIndexes {
		indexes = make(chan batchIndexes, 1)
		req.indexes = indexes
	}
	l.queue = append(l.queue, req)
	l.wakeGroup()
	if !l.running {
		l.running = true
		go l.run()
	}
	l.mu.Unlock()
	if indexes != nil {
		region := trace.StartRegion(context.Background(), "wal.prepare-indexes")
		indexed, err := prepareBatchIndexes(batch)
		region.End()
		indexes <- batchIndexes{indexed, err}
	}
	return <-req.done
}

// admissionError is called under mu. Preserve the uncertainty cause for queued
// and future callers as well as for the group that encountered it.
func (l *Log) admissionError() error {
	if l.poisoned != nil {
		return l.poisoned
	}
	if l.closed {
		return os.ErrClosed
	}
	return nil
}

func (l *Log) run() {
	var timer *time.Timer
	for {
		l.mu.Lock()
		if len(l.queue) == 0 {
			l.running = false
			l.cond.Broadcast()
			l.mu.Unlock()
			return
		}
		region := trace.StartRegion(context.Background(), "wal.coalesce")
		l.coalesce(&timer)
		region.End()
		l.mu.Unlock()

		// Leave prepared requests available for grouping while a checkpoint
		// or mapping publication holds the I/O fence. The durable append
		// rechecks the fence and capacity against the authority it acquires.
		wait := trace.StartRegion(context.Background(), "wal.writer-lock-wait")
		l.ioMu.Lock()
		wait.End()
		l.mu.Lock()
		group := l.queue
		l.queue = nil
		l.committing = len(group)
		l.cond.Broadcast()
		l.mu.Unlock()

		if trace.IsEnabled() {
			trace.Logf(context.Background(), "wal.group", "%d", len(group))
		}
		operation, err := l.appendGroup(group)
		outcome := newCommitOutcome(operation, err)
		l.mu.Lock()
		if !errors.Is(err, ErrCapacity) {
			l.lastOutcome.Store(&outcome)
		}
		if outcome.State == CommitUncertain {
			l.poisoned = err
			l.closeLive(err)
			for _, req := range l.queue {
				req.release()
				req.done <- err
			}
			l.queue = nil
			l.cond.Broadcast()
		}
		if outcome.State == CommitRolledBack && !errors.Is(err, ErrCapacity) {
			l.diagnoseRollback(outcome)
		}
		l.committing = 0
		l.lastGroup = outcome.At
		l.lastSize = len(group)
		if len(group) == 1 && len(l.queue) == 0 && l.preparing == 0 {
			l.appendPeak = 1
		}
		for _, req := range group {
			req.release()
			req.done <- err
		}
		l.mu.Unlock()
		l.ioMu.Unlock()
	}
}

// A lone writer proceeds immediately. During a burst, use the observed
// number of concurrent writers to let peers finish preparation or refill
// their queues after the previous acknowledgment. Preserve the full refill
// window for a healthy large group. When a group was already underfilled,
// wait briefly and extend the wait only while peers keep joining. The caller
// holds mu without taking ioMu.
func (l *Log) coalesce(timer **time.Timer) {
	goal := min(l.appendPeak, maxGroup)
	if !l.shouldCoalesce(goal) {
		return
	}
	if l.groupWake == nil {
		l.groupWake = make(chan struct{}, 1)
	}
	wait := groupWindow
	refill := goal >= 4 && l.queue[0].frame.End >= 64<<10
	trackProgress := refill && l.lastSize < goal-1
	if refill {
		wait = refillWindow
		if trackProgress {
			wait = refillQuiet
		}
	}
	stopAt := time.Now().Add(refillWindow)
	ready := len(l.queue)
	if *timer == nil {
		*timer = time.NewTimer(wait)
	} else {
		(*timer).Reset(wait)
	}
	defer (*timer).Stop()
	for l.shouldCoalesce(max(goal, l.appendPeak)) {
		l.mu.Unlock()
		select {
		case <-(*timer).C:
			l.mu.Lock()
			if refill && len(l.queue) == 1 && l.preparing == 0 && l.admissionError() == nil {
				// Give the next burst a fresh concurrency estimate when
				// a lone writer refills with no competing preparations.
				l.appendPeak = len(l.queue)
			}
			return
		case <-l.groupWake:
			l.mu.Lock()
			if trackProgress && len(l.queue) > ready {
				ready = len(l.queue)
				(*timer).Reset(min(refillQuiet, time.Until(stopAt)))
			}
		}
	}
}

func (l *Log) shouldCoalesce(goal int) bool {
	return l.admissionError() == nil && len(l.queue) < min(goal, maxGroup)
}

// wakeGroup is called with mu held. A full channel already carries a wakeup.
func (l *Log) wakeGroup() {
	select {
	case l.groupWake <- struct{}{}:
	default:
	}
}
