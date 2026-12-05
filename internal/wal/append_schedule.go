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
	maxGroup       = 32
	bulkFrameBytes = 64 << 10
	maxGroupBytes  = 8 << 20
	groupWindow    = 400 * time.Microsecond
	refillGrace    = 750 * time.Microsecond
	refillWindow   = 6 * time.Millisecond
	pacedWindow    = 2 * time.Millisecond
	// Preserve the observed cohort across gaps between paced writes. It is
	// still cheap to dispatch an isolated writer when nobody is preparing.
	writerIdle = 250 * time.Millisecond
)

type appendRequest struct {
	preparedBatch
	needsIndexes     bool
	preparingIndexes chan indexPreparation
	done             chan error
	traceContext     context.Context
}

type indexPreparation struct {
	batch preparedBatch
	err   error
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
	// Observe a refill while its requests are still reading. Validation
	// can finish on different processors before the first one queues.
	if l.running {
		l.appendPeak = max(l.appendPeak, l.admittedAppends()+l.committing)
	}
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
	return p.AppendValidatedContext(context.Background(), batch)
}

func (p *IngestPreparation) AppendValidatedContext(ctx context.Context, batch store.ValidatedBatch) error {
	return p.log.appendValidated(ctx, batch, p)
}

// Append waits for admission and for its entire batch to become durable and visible.
// Callers must keep payload and rows unmodified until Append returns.
func (l *Log) Append(payload []byte, rows []store.Row) error {
	opts, err := l.beginPreparation(nil, int64(len(payload))+frameHeader)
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
	return l.AppendValidatedContext(context.Background(), batch)
}

// AppendValidatedContext allows cancellation before the batch joins the
// commit queue. Once enqueued, its caller waits for a definite result and
// keeps the borrowed payload alive.
func (l *Log) AppendValidatedContext(ctx context.Context, batch store.ValidatedBatch) error {
	return l.appendValidated(ctx, batch, nil)
}

func (l *Log) appendValidated(ctx context.Context, batch store.ValidatedBatch, preparation *IngestPreparation) error {
	payload, _ := batch.Borrow()
	admission := trace.StartRegion(ctx, "wal.prepare-admission")
	opts, err := l.beginPreparationContext(ctx, preparation, int64(len(payload))+frameHeader)
	admission.End()
	if err != nil {
		return err
	}
	region := trace.StartRegion(ctx, "wal.prepare")
	prepared, err := prepareValidatedFrames(batch, opts)
	deferIndexes := prepared.frame.End >= deferredIndexFrameBytes
	if err == nil && !deferIndexes {
		prepared, err = prepareBatchIndexes(prepared)
	}
	region.End()
	return l.finishPreparationWithIndexes(ctx, prepared, err, deferIndexes)
}

// Reserve one slot before constructing artifacts. The owner has at most
// maxGroup prepared or preparing requests behind a group of at most maxGroup.
func (l *Log) beginPreparation(preparation *IngestPreparation, frameBytes int64) (prepareOptions, error) {
	return l.beginPreparationContext(context.Background(), preparation, frameBytes)
}

func (l *Log) beginPreparationContext(ctx context.Context, preparation *IngestPreparation, frameBytes int64) (prepareOptions, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.initCond()
	limit := maxGroup
	if frameBytes > maxGroupBytes/maxGroup {
		// Large requests can fill a byte-limited group with fewer peers.
		// Retain the smaller preparation bound for their posting scratch.
		limit /= 2
	}
	if l.preparing+len(l.queue) >= limit {
		wait := trace.StartRegion(ctx, "wal.prepare-slot-wait")
		var stop func() bool
		if ctx.Done() != nil {
			stop = context.AfterFunc(ctx, func() {
				l.mu.Lock()
				l.cond.Broadcast()
				l.mu.Unlock()
			})
		}
		for l.preparing+len(l.queue) >= limit && l.admissionError() == nil && ctx.Err() == nil {
			l.cond.Wait()
		}
		if stop != nil {
			stop()
		}
		wait.End()
	}
	// Keep the request counted while waiting for a slot. Wake the writer
	// if admission fails and removes it from the refill.
	defer func() {
		if preparation.finish() {
			l.wakeGroup()
		}
	}()
	if err := l.admissionError(); err != nil {
		trace.Log(ctx, "ingest.wal-admission", "owner closed or fenced")
		return prepareOptions{}, err
	}
	if err := ctx.Err(); err != nil {
		trace.Log(ctx, "ingest.wal-admission", "canceled before preparation")
		return prepareOptions{}, err
	}
	// The committed extent can rule out this individual append before
	// building its private frame and indexes. A group must still recheck
	// admission under the writer fence because the boundary can advance.
	room := l.tailRoom()
	if l.s == nil && (len(l.frames) >= MaxLiveFrames || frameBytes > room) {
		if trace.IsEnabled() {
			trace.Logf(ctx, "wal.capacity", "frames=%d/%d remaining_bytes=%d requested_bytes=%d",
				len(l.frames), MaxLiveFrames, room, frameBytes)
		}
		return prepareOptions{}, ErrCapacity
	}
	if !l.running && l.preparing == 0 && time.Since(l.lastGroup) >= writerIdle {
		l.appendPeak = 0
	}
	// Transfer the count under the same lock without waking the writer.
	preparation.finish()
	l.preparing++
	l.appendPeak = max(l.appendPeak, l.admittedAppends()+l.committing)
	return l.prepareOptions(), nil
}

func (l *Log) finishPreparation(batch preparedBatch, err error) error {
	return l.finishPreparationWithIndexes(context.Background(), batch, err, false)
}

func (l *Log) finishPreparationWithIndexes(ctx context.Context, batch preparedBatch, err error, deferIndexes bool) error {
	l.mu.Lock()
	l.preparing--
	if err == nil {
		err = l.admissionError()
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		l.cond.Broadcast()
		l.wakeGroup()
		l.mu.Unlock()
		batch.release()
		return err
	}
	req := &appendRequest{preparedBatch: batch, needsIndexes: deferIndexes, done: make(chan error, 1)}
	// Let wide bulk cohorts start private indexes once their bodies are
	// prepared. During refill, leave processors available for body readers
	// and overlap the remaining index work with disk sync.
	var indexes chan indexPreparation
	processors := runtime.GOMAXPROCS(0)
	if deferIndexes && batch.frame.End >= bulkFrameBytes && batch.options.contended &&
		processors >= 4 && l.appendPeak > 2*processors && l.receiving+l.preparing == 0 &&
		(batch.options.search || batch.options.events) {
		indexes = make(chan indexPreparation, 1)
		req.preparingIndexes = indexes
		req.needsIndexes = false
	}
	if trace.IsEnabled() {
		req.traceContext = ctx
		trace.Log(ctx, "ingest.queue", "accepted")
	}
	l.queue = append(l.queue, req)
	l.wakeGroup()
	if !l.running {
		l.running = true
		go l.run()
	}
	l.mu.Unlock()
	if indexes != nil {
		region := trace.StartRegion(ctx, "wal.prepare-indexes-ahead")
		indexed, err := prepareBatchIndexes(batch)
		region.End()
		indexes <- indexPreparation{indexed, err}
	}
	defer trace.StartRegion(ctx, "wal.await-receipt").End()
	return <-req.done
}

// Only the writer consumes preparation. Copy the derived fields individually
// because concurrent WAL and selector workers borrow the header and payload.
func (r *appendRequest) takeIndexes() error {
	if r.preparingIndexes == nil {
		return nil
	}
	wait := trace.StartRegion(context.Background(), "wal.wait-prepared-indexes")
	result := <-r.preparingIndexes
	wait.End()
	r.preparingIndexes = nil
	if result.err != nil {
		return result.err
	}
	b := result.batch
	r.frame.search, r.frame.requests = b.frame.search, b.frame.requests
	r.frame.shortEventTimes = b.frame.shortEventTimes
	r.frame.eventIPs, r.frame.eventRowBytes = b.frame.eventIPs, b.frame.eventRowBytes
	r.postings, r.options.events = b.postings, b.options.events
	return nil
}

func (r *appendRequest) release() {
	// A refused group can leave before it needs indexes. Join outstanding
	// preparation before the handler may recycle the borrowed request data.
	if r.preparingIndexes != nil {
		result := <-r.preparingIndexes
		r.preparingIndexes = nil
		result.batch.release()
	}
	r.preparedBatch.release()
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
		var write groupWrite
		digest := l.coalesce(&timer, &write)
		l.mu.Unlock()

		// Leave prepared requests available for grouping while a checkpoint
		// or mapping publication holds the I/O fence. The durable append
		// rechecks the fence and capacity against the authority it acquires.
		if !write.fenced {
			wait := trace.StartRegion(context.Background(), "wal.writer-lock-wait")
			l.ioMu.Lock()
			wait.End()
			write.fence = trace.StartRegion(context.Background(), "wal.writer-fence")
		}
		l.mu.Lock()
		count := l.commitGroupCount(l.queue)
		if digest.count > count {
			// Coalescing may have hashed frames that no longer fit
			// after a checkpoint changed the physical tail boundary.
			digest = groupDigest{}
		}
		group := l.queue[:count:count]
		l.queue = l.queue[count:]
		if len(l.queue) == 0 {
			l.queue = nil
		}
		l.committing = len(group)
		l.bulkCommit = len(group) >= 4 && group[0].frame.End >= bulkFrameBytes
		if trace.IsEnabled() {
			trace.Logf(context.Background(), "wal.dispatch", "ready=%d reading=%d preparing=%d peak=%d",
				len(group), l.receiving, l.preparing, l.appendPeak)
		}
		l.cond.Broadcast()
		l.mu.Unlock()

		if trace.IsEnabled() {
			trace.Logf(context.Background(), "wal.group", "%d", len(group))
			for _, req := range group {
				if req.traceContext != nil {
					trace.Log(req.traceContext, "ingest.queue", "dispatched")
				}
			}
		}
		operation, err := l.appendGroup(group, digest, write)
		if err != nil {
			l.extent = appendExtent{}
		}
		if trace.IsEnabled() && errors.Is(err, ErrCapacity) {
			trace.Logf(context.Background(), "wal.capacity", "frames=%d", len(group))
		}
		outcome := newCommitOutcome(operation, err)
		var discarded []*appendRequest
		l.mu.Lock()
		if !errors.Is(err, ErrCapacity) {
			l.lastOutcome.Store(&outcome)
		}
		if outcome.State == CommitUncertain {
			l.poisoned = err
			l.closeLive(err)
			discarded = l.queue
			l.queue = nil
			l.cond.Broadcast()
		}
		if outcome.State == CommitRolledBack && !errors.Is(err, ErrCapacity) {
			l.diagnoseRollback(outcome)
		}
		l.committing = 0
		l.lastGroup = outcome.At
		if err == nil && l.bulkCommit {
			l.lastBulk = outcome.At
		}
		l.bulkCommit = false
		l.mu.Unlock()
		l.ioMu.Unlock()
		write.fence.End()
		// Published artifacts now belong to the captured file. Drop
		// private buffers and hand off receipts outside the writer fence.
		for _, req := range group {
			if err != nil && req.traceContext != nil {
				trace.Log(req.traceContext, "ingest.commit-error", operation)
			}
			req.release()
			req.done <- err
		}
		if trace.IsEnabled() {
			trace.Logf(context.Background(), "wal.receipts", "count=%d operation=%s", len(group), operation)
		}
		for _, req := range discarded {
			if req.traceContext != nil {
				trace.Log(req.traceContext, "ingest.commit-error", "authority fenced")
			}
			req.release()
			req.done <- err
		}
	}
}

// A lone writer proceeds immediately. During a burst, let recent peers
// refill after acknowledgment. Spend the longer window on admitted work
// that is still reading or preparing. Partial refills get another short
// grace period within the same absolute deadline.
// The caller holds mu. A speculative prefix returns with ioMu held.
func (l *Log) coalesce(timer **time.Timer, write *groupWrite) (digest groupDigest) {
	region := trace.StartRegion(context.Background(), "wal.coalesce")
	defer func() { region.End() }()
	goal := min(max(l.appendPeak, l.admittedAppends()), maxGroup)
	if !l.shouldCoalesce(goal) {
		return digest
	}
	if l.groupWake == nil {
		l.groupWake = make(chan struct{}, 1)
	} else {
		select {
		case <-l.groupWake:
		default:
		}
	}
	grace, window := groupWindow, groupWindow
	dispatchReady := maxGroup
	bulk := goal >= 4 && l.queue[0].frame.End >= bulkFrameBytes
	estimatedBytes := int64(goal) * l.queue[0].frame.End
	refillWriteback := bulk && (estimatedBytes >= bulkWritebackBytes || goal >= 8 && estimatedBytes >= bulkWritebackBytes/2)
	if goal >= 8 && !bulk {
		// A wave of small bodies can arrive across scheduler turns too.
		// Group the wave so its first receipts do not trigger reads while
		// a succession of tiny commits still occupies the writer.
		grace, window = refillGrace, pacedWindow
	}
	if bulk {
		grace, window = refillGrace, refillWindow
		if goal > maxGroup/2 {
			// Let a full group form during the short grace. Once at
			// least three quarters of the observed writers are ready,
			// commit that work without waiting for stragglers.
			dispatchReady = (3*goal + 3) / 4
		}
		if l.suffix != nil {
			// The published digest is immutable. A checkpoint may replace
			// it while the mutex is released; appendGroup checks its identity.
			if sum, err := l.suffix.Clone(); err == nil {
				digest = groupDigest{base: l.suffix, sum: sum}
			}
		}
	}
	if !bulk && goal >= 8 && l.admittedAppends() == len(l.queue) && time.Since(l.lastGroup) >= refillWindow {
		// Recent cohort size is only a hint. On a new wave, spend the
		// longer refill budget once peers actually enter preparation.
		grace = groupWindow
	}
	start := time.Now()
	if trace.IsEnabled() && !l.lastGroup.IsZero() {
		trace.Logf(context.Background(), "wal.refill", "since_previous=%s goal=%d ready=%d", start.Sub(l.lastGroup), goal, len(l.queue))
	}
	if *timer == nil {
		*timer = time.NewTimer(grace)
	} else {
		(*timer).Reset(grace)
	}
	defer (*timer).Stop()
	observed := l.admittedAppends()
	initialReady := len(l.queue)
	refill, finalGrace := false, false
	var writingPrefix <-chan groupWrite
	for l.shouldCoalesce(max(goal, l.appendPeak)) {
		admitted := l.admittedAppends()
		if refill && len(l.queue) >= dispatchReady && writingPrefix == nil {
			return digest
		}
		if refill && admitted == len(l.queue) {
			l.observeMissedRefill(admitted)
			return digest
		}
		ready := l.queue[:len(l.queue):len(l.queue)]
		var writable []*appendRequest
		// Overlap one substantial prefix with the remaining preparations.
		// Keep the scheduler free to dispatch as soon as the group fills,
		// even if extent allocation or prefix writeback is still in flight.
		if refillWriteback && len(ready) >= (goal+1)/2 && admitted > len(ready) {
			writable = l.prepareRefillWrite(write, ready)
			if len(writable) != 0 {
				region.End()
				write.fence = trace.StartRegion(context.Background(), "wal.writer-fence")
				region = trace.StartRegion(context.Background(), "wal.coalesce-with-writeback")
			}
		}
		l.mu.Unlock()
		if len(writable) != 0 {
			// The writer joins the prefix before it extends or rolls back
			// the WAL. Selector staging can proceed concurrently.
			result := make(chan groupWrite, 1)
			write.refill, writingPrefix = result, result
			go func() {
				var prefix groupWrite
				prefix.writePrefix(l, writable)
				result <- prefix
			}()
		}
		if digest.sum != nil && digest.count < len(ready) {
			region := trace.StartRegion(context.Background(), "wal.authority-digest-preparation")
			digest.write(ready[digest.count:])
			region.End()
		}
		select {
		case <-(*timer).C:
			l.mu.Lock()
			remaining, admitted := window-time.Since(start), l.admittedAppends()
			switch {
			case remaining <= 0:
				l.observeMissedRefill(admitted)
				return digest
			case writingPrefix != nil && admitted > len(l.queue):
				// The commit must join this write anyway. Admit ready peers
				// until it finishes or the original refill deadline expires.
				refill = true
				(*timer).Reset(remaining)
			case finalGrace:
				return digest
			case len(l.queue) >= dispatchReady:
				if refill || len(l.queue) == initialReady || admitted == len(l.queue) {
					return digest
				}
				// A large cohort still making progress can often finish
				// in one more short turn. Let it share the sync instead
				// of separating the last few frames into a second group.
				refill, finalGrace = true, true
				dispatchReady = goal - goal/8
				(*timer).Reset(min(grace, remaining))
			case admitted > len(l.queue):
				refill = true
				(*timer).Reset(remaining)
			case admitted > observed:
				observed = admitted
				(*timer).Reset(min(grace, remaining))
			default:
				l.observeMissedRefill(admitted)
				return digest
			}
		case <-l.groupWake:
			l.mu.Lock()
		case prefix := <-writingPrefix:
			write.finishRefill(prefix)
			writingPrefix = nil
			l.mu.Lock()
			if write.err != nil {
				return digest
			}
		}
	}
	return digest
}

func (r *appendRequest) prepareIndexes() error {
	if trace.IsEnabled() {
		ctx := r.traceContext
		if ctx == nil {
			ctx = context.Background()
		}
		defer trace.StartRegion(ctx, "wal.prepare-indexes").End()
	}
	r.needsIndexes = false
	return r.buildIndexes()
}

// Bound a commit by both frames and bytes. This lets ordinary 32-writer
// traffic share one durability barrier while limiting write and rollback
// work. The decoded charge lets a fresh live queue hold a full group.
func appendGroupCount(queue []*appendRequest) int {
	var bytes int64
	limit := min(len(queue), maxGroup)
	for i, req := range queue[:limit] {
		bytes += max(req.frame.End, int64(req.liveBytes))
		if bytes > maxGroupBytes && i != 0 {
			return i
		}
	}
	return limit
}

// The I/O fence fixes the physical tail and its selected frame count.
// Commit a fitting prefix when capacity is tight so one large request
// cannot make earlier, admissible requests wait for the next checkpoint.
func (l *Log) commitGroupCount(queue []*appendRequest) int {
	count := appendGroupCount(queue)
	if l.s != nil || count <= 1 {
		return count
	}
	frames := MaxLiveFrames - len(l.frames)
	if frames <= 0 {
		// No request can fit. Return the entire group to capacity waiters.
		return count
	}
	room := l.tailRoom()
	if queue[0].frame.End > room {
		// Refuse consecutive requests that cannot fit individually, and
		// leave the first smaller request to be considered in order.
		for i, req := range queue[1:count] {
			if req.frame.End <= room {
				return i + 1
			}
		}
		return count
	}
	count = min(count, frames)
	for i, req := range queue[:count] {
		if req.frame.End > room {
			return i
		}
		room -= req.frame.End
	}
	return count
}

// Call under either Log.mu or the writer fence.
func (l *Log) tailRoom() int64 {
	return int64(MaxTailBytes) - l.offset + max(0, int64(len(magic))-l.authority.TailBase)
}

// AppendPending reports admitted body reads, preparation, or publication.
func (l *Log) AppendPending() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.admittedAppends()+l.committing != 0
}

// intakeActivityLocked distinguishes a sustained bulk refill from paced or
// sparse traffic. Call under Log.mu with the committed head it describes.
func (l *Log) intakeActivityLocked(now time.Time) (pending, bulk bool) {
	const refillHorizon = 2 * refillWindow
	pending = l.admittedAppends()+l.committing != 0
	bulk = l.bulkCommit || now.Sub(l.lastBulk) < refillHorizon && l.appendPeak >= 4
	return pending, bulk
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
	return l.admissionError() == nil && len(l.queue) < min(goal, maxGroup) && appendGroupCount(l.queue) == len(l.queue)
}

// wakeGroup is called with mu held. A full channel already carries a wakeup.
func (l *Log) wakeGroup() {
	select {
	case l.groupWake <- struct{}{}:
	default:
	}
}
