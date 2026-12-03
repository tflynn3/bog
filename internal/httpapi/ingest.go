package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"runtime/trace"
	"syscall"

	"bog/internal/store"
)

type appender interface {
	Append([]byte, []store.Row) error
}
type contextualAppender interface {
	AppendContext(context.Context, []byte, []store.Row) error
}

// ingestRefusal exposes a bounded, non-sensitive reason while preserving the
// existing response bodies used by clients.
func ingestRefusal(w http.ResponseWriter, category, message string) {
	w.Header().Set("Bog-Ingest-Refusal", category)
	http.Error(w, message, http.StatusServiceUnavailable)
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
	if admission != nil {
		if !admission.TryAcquire() {
			projectLimitReached(w, r, "write")
			return
		}
		defer admission.Release()
	}
	if r.ContentLength > store.MaxBatch {
		http.Error(w, "batch too large", http.StatusRequestEntityTooLarge)
		return
	}
	select {
	case a.slots <- struct{}{}:
		defer func() { <-a.slots }()
	default:
		ingestRefusal(w, "slots", "busy")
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
		if !b.reserve(r.Context(), charge, r.ContentLength >= 0) {
			ingestRefusal(w, "bytes", "busy")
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
			ingestRefusal(w, "bytes", "busy")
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
	if validatePolicy != nil {
		if err := validatePolicy(r.Context(), rows); err != nil {
			http.Error(w, "ingest policy unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	if canAppendValidated {
		err = appendValidated(r.Context(), batch)
	} else if w, ok := a.wal.(contextualAppender); ok {
		err = w.AppendContext(r.Context(), b, rows)
	} else {
		err = a.wal.Append(b, rows)
	}
	if isUncertainAppend(err) {
		a.fatal()
		return
	}
	if errors.Is(err, syscall.ENOSPC) {
		ingestRefusal(w, "storage", "disk full")
		return
	}
	if err != nil {
		category := "storage"
		if isWALCapacity(err) {
			category = "wal-tail"
		}
		ingestRefusal(w, category, "WAL unavailable")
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
