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

func TestStandaloneIngestCharge(t *testing.T) {
	for _, size := range []int{1, 64<<10 - 1, 64 << 10, 256 << 10, 256<<10 + 1, store.MaxBatch + 1} {
		plain := standaloneIngestCharge(size, false)
		pooled := standaloneIngestCharge(size, true)
		if plain <= uint64(size) || pooled-plain != uint64(store.BatchBufferCapacity(size)-size) {
			t.Errorf("size %d: charge %d unpooled, %d pooled", size, plain, pooled)
		}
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

func TestResourceConstructorAdmits32WritersAndBoundsSlots(t *testing.T) {
	entered := make(chan struct{}, 32)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	appender := admissionAppender(func(_ context.Context, batch store.ValidatedBatch) error {
		_, rows := batch.Borrow()
		if len(rows) != 1 || rows[0].Line != "admitted" {
			t.Error("invalid appended batch")
		}
		entered <- struct{}{}
		<-release
		return nil
	})
	api := NewWithPageSourceAndQueryResources(nil, appender, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	var wg sync.WaitGroup
	results := make(chan *httptest.ResponseRecorder, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := httptest.NewRecorder()
			api.ServeHTTP(out, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(admissionBatch)))
			results <- out
		}()
	}
	for i := 0; i < 32; i++ {
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("writers did not reach append")
		}
	}
	refused := httptest.NewRecorder()
	api.ServeHTTP(refused, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(admissionBatch)))
	if refused.Code != 503 || refused.Header().Get("Bog-Ingest-Refusal") != "slots" {
		t.Errorf("saturation: %d %q", refused.Code, refused.Header().Get("Bog-Ingest-Refusal"))
	}
	unblock()
	wg.Wait()
	close(results)
	for out := range results {
		if out.Code != 204 || out.Body.Len() != 0 {
			t.Errorf("response: %d %q", out.Code, out.Body.String())
		}
	}
	if len(api.slots) != 0 || api.standaloneIngest.used != 0 {
		t.Errorf("leaked reservations: %d slots, %d bytes", len(api.slots), api.standaloneIngest.used)
	}
}

func TestIngestRefusalCategories(t *testing.T) {
	for _, tc := range []struct {
		name      string
		budget    uint64
		appendErr error
		category  string
	}{
		{"bytes", 1, nil, "bytes"},
		{"disk", 1 << 20, syscall.ENOSPC, "storage"},
		{"append", 1 << 20, errors.New("private detail"), "storage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newIngestAdmissionTestAPI(1, tc.budget, func(context.Context, store.ValidatedBatch) error { return tc.appendErr })
			out := httptest.NewRecorder()
			api.ServeHTTP(out, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(admissionBatch)))
			if out.Code != 503 || out.Header().Get("Bog-Ingest-Refusal") != tc.category || strings.Contains(out.Body.String(), "private detail") {
				t.Fatalf("response %d %q %q", out.Code, out.Header().Get("Bog-Ingest-Refusal"), out.Body.String())
			}
			if len(api.slots) != 0 || api.standaloneIngest.used != 0 {
				t.Fatal("reservation leaked")
			}
		})
	}
}
