package httpapi

import (
	"container/list"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"runtime/trace"
	"sync"
	"syscall"
	"time"

	"bog/internal/store"
)

type appender interface {
	Append([]byte, []store.Row) error
}

type contextualAppender interface {
	AppendContext(context.Context, []byte, []store.Row) error
}

func (a *API) initIngest() {
	a.slots = make(chan struct{}, 16)
	a.fatal = func() { os.Exit(1) }
}

func compatibilityIngestBudget() *queryByteBudget {
	return &queryByteBudget{limit: 12 << 20, err: errors.New("ingest capacity exhausted")}
}

func (a *API) useProjectIngestAdmission(project *ProjectResources) {
	a.slots = project.ingestSlots
	a.ingestBytes = &project.ingestBytes
	a.fatal = project.uncertainAppend
}

// StandaloneIngestLimits bounds the number of admitted handlers and their
// combined request backing and decoder memory. Requests waiting for bytes
// hold a handler slot.
type StandaloneIngestLimits struct {
	Requests int
	Bytes    uint64
}

// ConfigureStandaloneIngest installs the standalone listener's ingest limits.
// Call during construction, before serving requests.
func (a *API) ConfigureStandaloneIngest(limits StandaloneIngestLimits) {
	a.slots = make(chan struct{}, limits.Requests)
	a.ingestBytes = nil
	a.standaloneIngest = &ingestByteAdmission{
		limit: limits.Bytes, slotWaiters: make(chan struct{}, max(1, limits.Requests/4)),
	}
}

type ingestByteAdmission struct {
	slotWaiters chan struct{}
	mu          sync.Mutex
	limit       uint64
	used        uint64
	waiters     list.List // *ingestByteWaiter, in arrival order
}

type ingestByteWaiter struct {
	charge  uint64
	ready   chan struct{}
	granted bool
}

const (
	ingestByteWait = time.Second
	// A slot can be held through a grouped file and directory sync.
	// Let a short commit finish before refusing a known-length refill.
	ingestSlotWait = 100 * time.Millisecond
)

// Leave a short, bounded queue for known-length uploads. A refill can
// overlap the completion of another connection, but slow uploads still
// exhaust the active slots and get a prompt overload response.
func (a *API) acquireIngestSlot(r *http.Request) bool {
	ctx := r.Context()
	b := a.standaloneIngest
	if b != nil && ctx.Err() != nil {
		return false
	}
	select {
	case a.slots <- struct{}{}:
		return true
	default:
	}
	if b == nil || r.ContentLength < 0 || r.ContentLength > store.MaxBatch {
		trace.Log(ctx, "ingest.slot-admission", "immediate refusal")
		return false
	}
	select {
	case b.slotWaiters <- struct{}{}:
		defer func() { <-b.slotWaiters }()
	default:
		trace.Log(ctx, "ingest.slot-admission", "wait queue full")
		return false
	}
	defer trace.StartRegion(ctx, "ingest.slot-wait").End()
	timer := time.NewTimer(ingestSlotWait)
	defer timer.Stop()
	select {
	case a.slots <- struct{}{}:
		if ctx.Err() == nil {
			trace.Log(ctx, "ingest.slot-admission", "acquired after wait")
			return true
		}
		<-a.slots
	case <-timer.C:
		trace.Log(ctx, "ingest.slot-admission", "wait deadline")
		return false
	case <-ctx.Done():
	}
	trace.Log(ctx, "ingest.slot-admission", "wait canceled")
	return false
}

// Only requests with a known length can wait for bytes. The handler slot
// bounds the number of waiters and the deadline bounds how long they can
// occupy those slots behind slow clients.
func (b *ingestByteAdmission) reserve(ctx context.Context, charge uint64, knownLength bool) bool {
	if ctx.Err() != nil || charge > b.limit {
		return false
	}
	b.mu.Lock()
	if b.waiters.Len() == 0 && charge <= b.limit-b.used {
		b.used += charge
		b.mu.Unlock()
		return true
	}
	if !knownLength {
		b.mu.Unlock()
		return false
	}
	wait, cancel := context.WithTimeout(ctx, ingestByteWait)
	defer cancel()
	defer trace.StartRegion(ctx, "ingest.byte-wait").End()
	w := &ingestByteWaiter{charge: charge, ready: make(chan struct{})}
	entry := b.waiters.PushBack(w)
	b.mu.Unlock()

	select {
	case <-w.ready:
	case <-wait.Done():
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if w.granted && wait.Err() == nil {
		trace.Log(ctx, "ingest.byte-admission", "acquired after wait")
		return true
	}
	if ctx.Err() != nil {
		trace.Log(ctx, "ingest.byte-admission", "wait canceled")
	} else {
		trace.Log(ctx, "ingest.byte-admission", "wait deadline")
	}
	if w.granted {
		b.used -= charge
	} else {
		b.waiters.Remove(entry)
	}
	b.grantWaiters()
	return false
}

func (b *ingestByteAdmission) release(charge uint64) {
	b.mu.Lock()
	b.used -= charge
	b.grantWaiters()
	b.mu.Unlock()
}

// Transfer the reservation before waking its new owner. A fast refill
// cannot repeatedly steal released bytes from other admitted requests.
func (b *ingestByteAdmission) grantWaiters() {
	for entry := b.waiters.Front(); entry != nil; entry = b.waiters.Front() {
		w := entry.Value.(*ingestByteWaiter)
		if w.charge > b.limit-b.used {
			return
		}
		b.waiters.Remove(entry)
		b.used += w.charge
		w.granted = true
		close(w.ready)
	}
}

func standaloneIngestCharge(limit int, pooled bool) uint64 {
	backing := limit
	if pooled {
		backing = store.BatchBufferCapacity(limit)
	}
	// Decoding can keep copied line text, rows and record spans live, with
	// extra space for slice growth and per-record JSON scratch. A compact
	// record needs at least 39 wire bytes and a row and span use 48 bytes.
	// Include fixed headroom for the decoder's 1,024-entry initial estimate
	// when the payload contains mostly blank lines.
	const decodeHeadroom = 64 << 10
	return uint64(backing) + 8*uint64(limit) + decodeHeadroom
}

func (a *API) ingest(w http.ResponseWriter, r *http.Request) {
	a.ingestBatch(w, r, nil, nil)
}

func (a *API) ingestBatch(w http.ResponseWriter, r *http.Request, admission ProjectWriteAdmission, validatePolicy func(context.Context, []store.Row) error) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if trace.IsEnabled() {
		ctx, task := trace.NewTask(r.Context(), "ingest")
		defer task.End()
		r = r.WithContext(ctx)
		trace.Logf(ctx, "ingest.request", "peer=%s content_length=%d", r.RemoteAddr, r.ContentLength)
	}
	if admission != nil {
		if !admission.TryAcquire() {
			projectLimitReached(w, r, "write")
			return
		}
		defer admission.Release()
	}
	if a.appendIngestBody(w, r, validatePolicy) {
		// Return the body buffer and ingress reservations before the empty
		// receipt can let another connection refill the writer cohort.
		defer trace.StartRegion(r.Context(), "ingest.receipt").End()
		w.WriteHeader(http.StatusNoContent)
	}
}

func (a *API) appendIngestBody(w http.ResponseWriter, r *http.Request, validatePolicy func(context.Context, []store.Row) error) bool {
	if r.ContentLength > store.MaxBatch {
		http.Error(w, "batch too large", http.StatusRequestEntityTooLarge)
		return false
	}
	admitSlot := trace.StartRegion(r.Context(), "ingest.slot-admission")
	acquired := a.acquireIngestSlot(r)
	admitSlot.End()
	if !acquired {
		stage := "handler slots full"
		if r.Context().Err() != nil {
			stage = "handler admission canceled"
		}
		trace.Log(r.Context(), "ingest.refused", stage)
		a.traceIngestAdmission(r.Context(), 0)
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return false
	}
	defer func() { <-a.slots }()
	limit := int64(store.MaxBatch + 1)
	if r.ContentLength >= 0 {
		limit = min(limit, r.ContentLength+1)
	}
	validated, canAppendValidated := a.wal.(store.ValidatedBatchAppender)
	// Large standalone batches can keep their unescaped lines in the body
	// they already own. Keep the same conservative admission charge for
	// both layouts.
	const minOwnedBodyBytes = 64 << 10
	reuseBody := canAppendValidated && r.ContentLength >= 0 && validatePolicy == nil
	ownedBody := a.standaloneIngest != nil && reuseBody && r.ContentLength >= minOwnedBodyBytes
	if b := a.standaloneIngest; b != nil {
		charge := standaloneIngestCharge(int(limit), reuseBody)
		admit := trace.StartRegion(r.Context(), "ingest.byte-admission")
		reserved := b.reserve(r.Context(), charge, r.ContentLength >= 0)
		admit.End()
		if !reserved {
			trace.Log(r.Context(), "ingest.refused", "byte reservation refused")
			a.traceIngestAdmission(r.Context(), charge)
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return false
		}
		defer b.release(charge)
	} else {
		reserved := queryReservation{budget: a.ingestBytes}
		charge := uint64(limit)
		if reuseBody {
			charge = uint64(store.BatchBufferCapacity(int(limit)))
		}
		if validatePolicy != nil {
			// Account for request backing, decoded rows and policy line slices,
			// and the WAL's validation pass while the request is still live.
			charge *= 8
		}
		if err := reserved.grow(charge); err != nil {
			trace.Log(r.Context(), "ingest.refused", "byte reservation refused")
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return false
		}
		defer reserved.release()
	}
	var appendValidated func(context.Context, store.ValidatedBatch) error
	if canAppendValidated {
		appendValidated = validated.AppendValidatedContext
		if prep, ok := a.wal.(interface {
			PrepareIngest() (func(context.Context, store.ValidatedBatch) error, func())
		}); ok {
			var release func()
			appendValidated, release = prep.PrepareIngest()
			defer release()
		}
	}
	var buffer []byte
	if r.ContentLength >= 0 || a.standaloneIngest != nil {
		if reuseBody && !ownedBody {
			buffer = store.TakeBatchBuffer(int(limit))
			defer store.PutBatchBuffer(buffer)
		} else {
			buffer = make([]byte, limit)
		}
	}
	bodyRead := trace.StartRegion(r.Context(), "ingest.read-body")
	b, err := readIngestBody(r.Body, limit, buffer)
	bodyRead.End()
	if len(b) > store.MaxBatch {
		http.Error(w, "batch too large", http.StatusRequestEntityTooLarge)
		return false
	}
	if err != nil || (r.ContentLength >= 0 && int64(len(b)) != r.ContentLength) {
		http.Error(w, "incomplete body", http.StatusBadRequest)
		return false
	}
	if a.standaloneIngest != nil {
		if err := r.Context().Err(); err != nil {
			trace.Logf(r.Context(), "ingest.refused", "before decode: %v", err)
			http.Error(w, "WAL unavailable", http.StatusServiceUnavailable)
			return false
		}
	}
	var batch store.ValidatedBatch
	var rows []store.Row
	decode := trace.StartRegion(r.Context(), "ingest.decode")
	if ownedBody {
		batch, err = store.DecodeOwnedValidatedBatch(b)
	} else if canAppendValidated {
		batch, err = store.DecodeBorrowedValidatedBatch(b)
		if validatePolicy != nil {
			rows = batch.Rows()
		}
	} else {
		rows, err = store.DecodeIngest(b)
	}
	decode.End()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	if trace.IsEnabled() && canAppendValidated {
		bounds := batch.Bounds()
		trace.Logf(r.Context(), "ingest.batch", "rows=%d min=%s max=%s", batch.RecordCount(), bounds.MinTime, bounds.MaxTime)
	}
	if validatePolicy != nil {
		if err := validatePolicy(r.Context(), rows); err != nil {
			http.Error(w, "ingest policy unavailable", http.StatusServiceUnavailable)
			return false
		}
	}
	appendRegion := trace.StartRegion(r.Context(), "ingest.append")
	if canAppendValidated {
		err = appendValidated(r.Context(), batch)
	} else if w, ok := a.wal.(contextualAppender); ok {
		err = w.AppendContext(r.Context(), b, rows)
	} else {
		err = a.wal.Append(b, rows)
	}
	appendRegion.End()
	if isUncertainAppend(err) {
		trace.Log(r.Context(), "ingest.refused", "authority uncertain")
		a.fatal()
		return false
	}
	if errors.Is(err, syscall.ENOSPC) {
		trace.Log(r.Context(), "ingest.refused", "disk full")
		http.Error(w, "disk full", http.StatusServiceUnavailable)
		return false
	}
	if err != nil {
		stage := "WAL unavailable"
		if isAppendCapacity(err) {
			stage = "WAL tail capacity"
		} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			stage = "request canceled"
		}
		trace.Log(r.Context(), "ingest.refused", stage)
		if trace.IsEnabled() {
			trace.Logf(r.Context(), "ingest.append-error", "%v", err)
		}
		http.Error(w, "WAL unavailable", http.StatusServiceUnavailable)
		return false
	}
	return true
}

func (a *API) traceIngestAdmission(ctx context.Context, charge uint64) {
	b := a.standaloneIngest
	if b == nil || !trace.IsEnabled() {
		return
	}
	b.mu.Lock()
	used, waiters := b.used, b.waiters.Len()
	b.mu.Unlock()
	trace.Logf(ctx, "ingest.admission-state", "handlers=%d/%d slot_waiters=%d/%d bytes=%d/%d byte_waiters=%d charge=%d",
		len(a.slots), cap(a.slots), len(b.slotWaiters), cap(b.slotWaiters), used, b.limit, waiters, charge)
}

func readIngestBody(body io.Reader, limit int64, b []byte) ([]byte, error) {
	if b == nil {
		return io.ReadAll(io.LimitReader(body, limit))
	}
	read := 0
	for read < len(b) {
		n, err := body.Read(b[read:])
		read += n
		if err == io.EOF {
			break
		}
		if err != nil {
			return b[:read], err
		}
	}
	return b[:read], nil
}
