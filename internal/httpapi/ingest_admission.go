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
	a.standaloneIngest = &ingestByteAdmission{limit: limits.Bytes}
}

type ingestByteAdmission struct {
	mu      sync.Mutex
	limit   uint64
	used    uint64
	waiters list.List // *ingestByteWaiter, in arrival order
}

type ingestByteWaiter struct {
	charge  uint64
	ready   chan struct{}
	granted bool
}

const ingestByteWait = time.Second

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
		return true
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
	select {
	case a.slots <- struct{}{}:
		defer func() { <-a.slots }()
	default:
		trace.Log(r.Context(), "ingest.admission", "handler slots full")
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	if r.ContentLength > store.MaxBatch {
		http.Error(w, "batch too large", http.StatusRequestEntityTooLarge)
		return
	}
	limit := int64(store.MaxBatch + 1)
	if r.ContentLength >= 0 {
		limit = min(limit, r.ContentLength+1)
	}
	validated, canAppendValidated := a.wal.(store.ValidatedBatchAppender)
	reuseBody := canAppendValidated && r.ContentLength >= 0 && validatePolicy == nil
	if b := a.standaloneIngest; b != nil {
		charge := standaloneIngestCharge(int(limit), reuseBody)
		admit := trace.StartRegion(r.Context(), "ingest.byte-admission")
		reserved := b.reserve(r.Context(), charge, r.ContentLength >= 0)
		admit.End()
		if !reserved {
			trace.Log(r.Context(), "ingest.admission", "byte reservation refused")
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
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
			trace.Log(r.Context(), "ingest.admission", "byte reservation refused")
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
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
		if reuseBody {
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
		return
	}
	if err != nil || (r.ContentLength >= 0 && int64(len(b)) != r.ContentLength) {
		http.Error(w, "incomplete body", http.StatusBadRequest)
		return
	}
	if a.standaloneIngest != nil && r.Context().Err() != nil {
		http.Error(w, "WAL unavailable", http.StatusServiceUnavailable)
		return
	}
	var batch store.ValidatedBatch
	var rows []store.Row
	decode := trace.StartRegion(r.Context(), "ingest.decode")
	if canAppendValidated {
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
		return
	}
	if trace.IsEnabled() && canAppendValidated {
		bounds := batch.Bounds()
		trace.Logf(r.Context(), "ingest.batch", "rows=%d min=%s max=%s", batch.RecordCount(), bounds.MinTime, bounds.MaxTime)
	}
	if validatePolicy != nil {
		if err := validatePolicy(r.Context(), rows); err != nil {
			http.Error(w, "ingest policy unavailable", http.StatusServiceUnavailable)
			return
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
		return
	}
	if errors.Is(err, syscall.ENOSPC) {
		trace.Log(r.Context(), "ingest.refused", "disk full")
		http.Error(w, "disk full", http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		stage := "WAL unavailable"
		if isAppendCapacity(err) {
			stage = "WAL tail capacity"
		} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			stage = "request canceled"
		}
		trace.Log(r.Context(), "ingest.refused", stage)
		http.Error(w, "WAL unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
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
