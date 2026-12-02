package wal

import (
	"context"
	"errors"
	"os"
	"runtime"
	"runtime/trace"
	"time"

	"bog/internal/store"
)

const (
	maxGroup     = 16
	groupWindow  = 400 * time.Microsecond
	refillGrace  = 2 * time.Millisecond
	refillWindow = 6 * time.Millisecond
	writerIdle   = 25 * time.Millisecond
)

type appendRequest struct {
	preparedBatch
	needsIndexes bool
	indexErr     error
	done         chan error
}

// IngestPreparation tracks an admitted handler until it enters WAL preparation
// or abandons the request. It does not reserve a WAL slot. Its state is
// protected by the owner's mutex.
type IngestPreparation struct {
	log    *Log
	active bool
}

func (l *Log) TrackIngestPreparation() *IngestPreparation {
	l.mu.Lock()
	l.receiving++
	l.wakeGroup()
	l.mu.Unlock()
	return &IngestPreparation{log: l, active: true}
}

// Close abandons an outstanding preparation. It is safe after AppendValidated
// and may run more than once.
func (p *IngestPreparation) Close() {
	p.log.mu.Lock()
	defer p.log.mu.Unlock()
	if p.finish() {
		p.log.wakeGroup()
	}
}

// finish is called with the owner's mutex held.
func (p *IngestPreparation) finish() bool {
	if p == nil || !p.active {
		return false
	}
	p.active = false
	p.log.receiving--
	return true
}

// AppendValidated transfers the tracked request to the WAL. A caller can
// retry after a capacity refusal, which leaves the preparation consumed.
func (p *IngestPreparation) AppendValidated(batch store.ValidatedBatch) error {
	return p.log.appendValidated(batch, p)
}

// Append waits for admission and for its entire batch to become durable and visible.
// Callers must keep payload and rows unmodified until Append returns.
func (l *Log) Append(payload []byte, rows []store.Row) error {
	opts, err := l.beginPreparation(nil)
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
	return l.appendValidated(batch, nil)
}

func (l *Log) appendValidated(batch store.ValidatedBatch, preparation *IngestPreparation) error {
	opts, err := l.beginPreparation(preparation)
	if err != nil {
		return err
	}
	region := trace.StartRegion(context.Background(), "wal.prepare")
	prepared, err := prepareValidatedFrames(batch, opts)
	deferIndexes := prepared.frame.End >= 64<<10
	if err == nil && !deferIndexes {
		prepared, err = prepareBatchIndexes(prepared)
	}
	region.End()
	return l.finishPreparationWithIndexes(prepared, err, deferIndexes)
}

// Reserve one slot before constructing artifacts. The owner has at most
// maxGroup prepared or preparing requests behind a group of at most maxGroup.
func (l *Log) beginPreparation(preparation *IngestPreparation) (prepareOptions, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.initCond()
	for l.preparing+len(l.queue) >= maxGroup && l.admissionError() == nil {
		l.cond.Wait()
	}
	// Keep the request counted while waiting for a slot, and transfer the
	// count under the same lock so coalescing sees exactly one preparation.
	if preparation.finish() {
		l.wakeGroup()
	}
	if err := l.admissionError(); err != nil {
		return prepareOptions{}, err
	}
	if !l.running && l.preparing == 0 && time.Since(l.lastGroup) >= writerIdle {
		l.appendPeak = 0
	}
	l.preparing++
	l.appendPeak = max(l.appendPeak, l.admittedAppends()+l.committing)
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
	req := &appendRequest{preparedBatch: batch, needsIndexes: deferIndexes, done: make(chan error, 1)}
	l.queue = append(l.queue, req)
	l.wakeGroup()
	if !l.running {
		l.running = true
		go l.run()
	}
	l.mu.Unlock()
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
		if trace.IsEnabled() {
			trace.Logf(context.Background(), "wal.dispatch", "ready=%d preparing=%d peak=%d",
				len(group), l.preparing+l.receiving, l.appendPeak)
		}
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
		for _, req := range group {
			req.release()
			req.done <- err
		}
		l.mu.Unlock()
		l.ioMu.Unlock()
	}
}

// A lone writer proceeds immediately. During a burst, let recent peers
// refill after acknowledgment. Spend the longer window on admitted work
// that is still reading or preparing. Partial refills get another short
// grace period within the same absolute deadline.
// The caller holds mu without taking ioMu.
func (l *Log) coalesce(timer **time.Timer) {
	goal := min(l.appendPeak, maxGroup)
	if !l.shouldCoalesce(goal) {
		return
	}
	if l.groupWake == nil {
		l.groupWake = make(chan struct{}, 1)
	}
	grace, window := groupWindow, groupWindow
	if goal >= 4 && l.queue[0].frame.End >= 64<<10 {
		grace, window = refillGrace, refillWindow
	}
	start := time.Now()
	if *timer == nil {
		*timer = time.NewTimer(grace)
	} else {
		(*timer).Reset(grace)
	}
	defer (*timer).Stop()
	prepareDuringRefill := window == refillWindow && runtime.GOMAXPROCS(0) == 1
	prepared := 0
	observed := l.admittedAppends()
	refill := false
	for l.shouldCoalesce(max(goal, l.appendPeak)) {
		admitted := l.admittedAppends()
		if refill && admitted == len(l.queue) {
			l.observeMissedRefill(admitted)
			return
		}
		// On one processor the group's index work can outlast its syncs.
		// Prepare bounded ready frames while waiting for peers, checking
		// the dispatch conditions between frames. Maintenance can still
		// acquire the writer fence while this work runs.
		if prepareDuringRefill && prepared < len(l.queue) && time.Since(start) < grace {
			req := l.queue[prepared]
			prepared++
			if req.needsIndexes && req.frame.End <= 256<<10 && len(req.rows) <= 1024 &&
				req.options.projector.ScanScratchBytes() == 0 {
				l.mu.Unlock()
				req.indexErr = req.prepareIndexes()
				// Give the HTTP handlers sharing this processor a chance
				// to finish their refill before preparing another frame.
				runtime.Gosched()
				l.mu.Lock()
			}
			continue
		}
		l.mu.Unlock()
		select {
		case <-(*timer).C:
			l.mu.Lock()
			remaining, admitted := window-time.Since(start), l.admittedAppends()
			switch {
			case remaining <= 0:
				l.observeMissedRefill(admitted)
				return
			case admitted > len(l.queue):
				refill = true
				(*timer).Reset(remaining)
			case admitted > observed:
				observed = admitted
				(*timer).Reset(min(grace, remaining))
			default:
				l.observeMissedRefill(admitted)
				return
			}
		case <-l.groupWake:
			l.mu.Lock()
		}
	}
}

func (r *appendRequest) prepareIndexes() error {
	defer trace.StartRegion(context.Background(), "wal.prepare-indexes").End()
	r.needsIndexes = false
	return r.buildIndexes()
}

func (l *Log) admittedAppends() int {
	return len(l.queue) + l.preparing + l.receiving
}

func (l *Log) observeMissedRefill(admitted int) {
	if l.admissionError() == nil && admitted < l.appendPeak {
		// Adjust gradually when writers really leave. A delayed peer
		// should not collapse the refill target for the next group.
		l.appendPeak--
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
