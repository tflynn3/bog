package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

const admissionBatch = "{\"ts\":\"2026-01-01T00:00:00Z\",\"line\":\"admitted\"}\n"

type admissionAppender func(context.Context, store.ValidatedBatch) error

func (f admissionAppender) Append([]byte, []store.Row) error {
	panic("ingest bypassed the validated append path")
}

func (f admissionAppender) AppendValidatedContext(ctx context.Context, batch store.ValidatedBatch) error {
	return f(ctx, batch)
}

func newIngestAdmissionTestAPI(slots int, bytes uint64, appendBatch admissionAppender) *API {
	api := NewWithPageSource(nil, appendBatch, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget)
	api.ConfigureStandaloneIngest(StandaloneIngestLimits{Requests: slots, Bytes: bytes})
	return api
}

type ingestReceiptWriter struct {
	*httptest.ResponseRecorder
	onReceipt func()
}

func (w ingestReceiptWriter) WriteHeader(code int) {
	w.ResponseRecorder.WriteHeader(code)
	if code == http.StatusNoContent {
		w.onReceipt()
	}
}

func TestStandaloneIngestReleasesAdmissionBeforeReceipt(t *testing.T) {
	charge := standaloneIngestCharge(len(admissionBatch)+1, true)
	api := newIngestAdmissionTestAPI(1, charge, func(context.Context, store.ValidatedBatch) error { return nil })
	req := func() *http.Request {
		return httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(admissionBatch))
	}
	first := httptest.NewRecorder()
	next := httptest.NewRecorder()
	api.ServeHTTP(ingestReceiptWriter{first, func() { api.ServeHTTP(next, req()) }}, req())
	for _, r := range []*httptest.ResponseRecorder{first, next} {
		if r.Code != http.StatusNoContent || r.Body.Len() != 0 {
			t.Fatalf("receipt = %d %q, want empty 204", r.Code, r.Body)
		}
	}
}

func TestStandaloneIngestSlotHandoff(t *testing.T) {
	for _, action := range []string{"release", "cancel", "timeout"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api := newIngestAdmissionTestAPI(1, 1<<20, func(context.Context, store.ValidatedBatch) error { return nil })
				request := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(admissionBatch))
				if !api.acquireIngestSlot(request) {
					t.Fatal("initial slot refused")
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				waiting := make(chan bool, 1)
				go func() { waiting <- api.acquireIngestSlot(request.WithContext(ctx)) }()
				synctest.Wait()
				if api.acquireIngestSlot(request) {
					t.Fatal("request bypassed the active slot and wait queue")
				}
				switch action {
				case "release":
					// A filesystem commit can outlast a short scheduling turn.
					time.Sleep(3 * ingestSlotWait / 4)
					<-api.slots
				case "cancel":
					cancel()
				}
				if got := <-waiting; got != (action == "release") {
					t.Fatalf("slot acquisition = %v after %s", got, action)
				}
				<-api.slots
				if len(api.standaloneIngest.slotWaiters) != 0 || !api.acquireIngestSlot(request) {
					t.Fatal("slot or waiter leaked")
				}
				<-api.slots
			})
		})
	}
}

func TestCanceledStandaloneIngestLeavesSlotAvailable(t *testing.T) {
	api := newIngestAdmissionTestAPI(1, 1<<20, func(context.Context, store.ValidatedBatch) error { return nil })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ingest", strings.NewReader(admissionBatch))
	if api.acquireIngestSlot(request) || len(api.slots) != 0 {
		t.Fatal("canceled request reserved a slot")
	}
}

func TestStandaloneIngestCharge(t *testing.T) {
	for _, size := range []int{1, 64<<10 - 1, 64 << 10, 256 << 10, 256<<10 + 1, store.MaxBatch + 1} {
		plain := standaloneIngestCharge(size, false)
		pooled := standaloneIngestCharge(size, true)
		if plain <= uint64(size) || pooled-plain != uint64(store.BatchBufferCapacity(size)-size) {
			t.Errorf("size %d: charge %d unpooled, %d pooled", size, plain, pooled)
		}
	}
}

func TestStandaloneIngestByteHandoff(t *testing.T) {
	for _, cancelHead := range []bool{false, true} {
		name := "release to oldest waiter"
		if cancelHead {
			name = "cancel head unblocks next waiter"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &ingestByteAdmission{limit: 10}
				if !b.reserve(t.Context(), 8, true) {
					t.Fatal("initial reservation refused")
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				first, second := make(chan bool, 1), make(chan bool, 1)
				go func() { first <- b.reserve(ctx, 9, true) }()
				synctest.Wait()
				go func() { second <- b.reserve(t.Context(), 2, true) }()
				synctest.Wait()
				select {
				case <-second:
					t.Fatal("new request bypassed the waiting reservation")
				default:
				}
				if b.reserve(t.Context(), 1, false) {
					t.Fatal("unknown length bypassed the waiting reservation")
				}
				if cancelHead {
					cancel()
					if <-first || !<-second {
						t.Fatal("cancellation failed to transfer the available bytes")
					}
					b.release(10)
				} else {
					b.release(8)
					if !<-first {
						t.Fatal("first waiter did not receive released capacity")
					}
					b.release(9)
					if !<-second {
						t.Fatal("second waiter did not receive released capacity")
					}
					b.release(2)
				}
				if b.used != 0 || b.waiters.Len() != 0 {
					t.Fatalf("leaked reservation: bytes=%d, waiters=%d", b.used, b.waiters.Len())
				}
			})
		})
	}
}

func TestStandaloneIngestWaitsForAppendReservation(t *testing.T) {
	payload := admissionBatch + strings.Repeat("\n", 128<<10)
	charge := standaloneIngestCharge(len(payload)+1, true)
	for _, action := range []string{"release", "cancel", "timeout", "unknown length"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				holdAppend := make(chan struct{})
				releaseAppend := sync.OnceFunc(func() { close(holdAppend) })
				defer releaseAppend()
				appendCalls := 0
				budget := charge
				if action == "unknown length" {
					budget = standaloneIngestCharge(store.MaxBatch+1, false)
				}
				api := newIngestAdmissionTestAPI(2, budget, func(_ context.Context, batch store.ValidatedBatch) error {
					appendCalls++
					if appendCalls == 1 {
						<-holdAppend
					}
					data, rows := batch.Borrow()
					if string(data) != payload || len(rows) != 1 || rows[0].Line != "admitted" {
						t.Error("append received altered request data")
					}
					return nil
				})
				first := httptest.NewRecorder()
				go api.ServeHTTP(first, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(payload)))
				synctest.Wait()
				if appendCalls != 1 || api.standaloneIngest.used != charge || first.Code == http.StatusNoContent {
					t.Fatalf("blocked append: calls %d, charge %d, response %d %q",
						appendCalls, api.standaloneIngest.used, first.Code, first.Body.String())
				}

				read := false
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				body := trackedIngestReader{strings.NewReader(payload), func() { read = true }}
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ingest", body)
				if action != "unknown length" {
					req.ContentLength = int64(len(payload))
				}
				second := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					defer close(done)
					api.ServeHTTP(second, req)
				}()
				synctest.Wait()
				if read || appendCalls != 1 {
					t.Fatal("read or append began while the first append held the only byte reservation")
				}
				switch action {
				case "release":
					releaseAppend()
					<-done
					if second.Code != http.StatusNoContent || second.Body.Len() != 0 || !read || appendCalls != 2 {
						t.Fatalf("after release: %d %q, body read %t, calls %d",
							second.Code, second.Body.String(), read, appendCalls)
					}
				case "cancel":
					cancel()
					<-done
				case "timeout", "unknown length":
					<-done
				}
				if action != "release" {
					assertQueryRejection(t, second, http.StatusServiceUnavailable, "busy")
					if read || appendCalls != 1 || len(api.slots) != 1 || api.standaloneIngest.used != charge {
						t.Fatal("refused request did not release its slot or interfered with the active append")
					}
					releaseAppend()
				}
				synctest.Wait()
				if first.Code != http.StatusNoContent || first.Body.Len() != 0 || len(api.slots) != 0 ||
					api.standaloneIngest.used != 0 {
					t.Fatalf("first request: %d %q, slots %d, bytes %d",
						first.Code, first.Body.String(), len(api.slots), api.standaloneIngest.used)
				}
			})
		})
	}
}

type ingestPadding struct{}

func (ingestPadding) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = '\n'
	}
	return len(p), nil
}

type ingestReadError struct{}

func (ingestReadError) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

type admissionReaderFunc func([]byte) (int, error)

func (f admissionReaderFunc) Read(p []byte) (int, error) { return f(p) }

func TestStandaloneIngestReleasesReservations(t *testing.T) {
	paddedBatch := func(size int) io.Reader {
		return io.MultiReader(strings.NewReader(admissionBatch), io.LimitReader(ingestPadding{}, int64(size-len(admissionBatch))))
	}
	for _, tc := range []struct {
		name       string
		reader     io.Reader
		length     int64
		appendErr  error
		status     int
		response   string
		wantAppend bool
	}{
		{"oversized length", strings.NewReader(admissionBatch), store.MaxBatch + 1, nil, 413, "batch too large\n", false},
		{"oversized stream", paddedBatch(store.MaxBatch + 2), -1, nil, 413, "batch too large\n", false},
		{"maximum length", paddedBatch(store.MaxBatch), store.MaxBatch, nil, 204, "", true},
		{"maximum stream", paddedBatch(store.MaxBatch), -1, nil, 204, "", true},
		{"short body", strings.NewReader(admissionBatch), int64(len(admissionBatch) + 1), nil, 400, "incomplete body\n", false},
		{"read error", ingestReadError{}, -1, nil, 400, "incomplete body\n", false},
		{"empty stream", strings.NewReader(""), -1, nil, 400, "empty batch\n", false},
		{"invalid NDJSON", strings.NewReader("bad"), 3, nil, 400, "line 1: invalid JSON\n", false},
		{"out of space", strings.NewReader(admissionBatch), -1, syscall.ENOSPC, 503, "disk full\n", true},
		{"append failed", strings.NewReader(admissionBatch), -1, errors.New("commit failed"), 503, "WAL unavailable\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			appendCalls, bytesRead := 0, 0
			api := newIngestAdmissionTestAPI(1, standaloneIngestCharge(store.MaxBatch+1, false), func(_ context.Context, batch store.ValidatedBatch) error {
				appendCalls++
				_, rows := batch.Borrow()
				if len(rows) != 1 || rows[0].Line != "admitted" {
					t.Errorf("unexpected rows: %+v", rows)
				}
				return tc.appendErr
			})
			body := admissionReaderFunc(func(p []byte) (int, error) {
				n, err := tc.reader.Read(p)
				bytesRead += n
				return n, err
			})
			req := httptest.NewRequest(http.MethodPost, "/ingest", body)
			req.ContentLength = tc.length
			recorder := httptest.NewRecorder()
			api.ServeHTTP(recorder, req)
			if recorder.Code != tc.status || recorder.Body.String() != tc.response ||
				(appendCalls == 1) != tc.wantAppend || len(api.slots) != 0 || api.standaloneIngest.used != 0 {
				t.Fatalf("response %d %q, appends %d, slots %d, bytes %d",
					recorder.Code, recorder.Body.String(), appendCalls, len(api.slots), api.standaloneIngest.used)
			}
			if bytesRead > store.MaxBatch+1 || tc.length > store.MaxBatch && bytesRead != 0 {
				t.Fatalf("read %d bytes for Content-Length %d", bytesRead, tc.length)
			}
		})
	}
}
