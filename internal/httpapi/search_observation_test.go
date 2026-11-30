package httpapi

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

func TestSearchObservationIncludesAdmissionAndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		source := &testEventSource{
			legacyPageSource: &legacyPageSource{store: &store.Store{}},
			scan: func(*store.QueryWork, func(EventRow) error) error {
				close(entered)
				<-release
				return nil
			},
		}
		type observation struct {
			route   SearchRoute
			result  SearchResult
			elapsed time.Duration
			closed  int
		}
		recorded := make(chan observation, 4)
		a := NewWithPageSourceAndQueryResources(source, nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits(),
			func(route SearchRoute, result SearchResult, elapsed time.Duration) {
				sample := observation{route: route, result: result, elapsed: elapsed}
				if route == SearchRouteEvents {
					sample.closed = source.closed
				}
				recorded <- sample
			})
		closeRetirementTestAPI(t, a)
		out := httptest.NewRecorder()
		go func() {
			defer close(done)
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
		}()
		defer func() {
			unblock()
			waitForAdmission(t, done, "event search to finish")
		}()
		waitForAdmission(t, entered, "event scan")
		assertQueryRejection(t, requestCapturePage(a, ""), http.StatusServiceUnavailable, "query capacity exhausted")
		if got := waitForAdmission(t, recorded, "admission observation"); got.route != SearchRouteQuery || got.result != SearchResultOther {
			t.Fatalf("query refusal observation = %+v", got)
		}
		select {
		case got := <-recorded:
			t.Fatalf("observation before event handler returned: %+v", got)
		default:
		}
		time.Sleep(50 * time.Millisecond)
		unblock()
		waitForAdmission(t, done, "event search to finish")
		if got := waitForAdmission(t, recorded, "event observation"); got != (observation{SearchRouteEvents, SearchResultEmpty, 50 * time.Millisecond, 1}) {
			t.Fatalf("event observation = %+v, want empty after 50ms and capture close", got)
		}
		if out.Code != http.StatusOK || out.Body.Len() != 0 || len(recorded) != 0 {
			t.Fatalf("event response = %d %q, extra observations = %d", out.Code, out.Body, len(recorded))
		}
	})
}

func TestSearchObservationUsesTypedWorkError(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		err           error
		code          int
		result        SearchResult
	}{
		{"wrapped work budget", "query work budget exhausted", fmt.Errorf("scan: %w", store.ErrQueryWorkExhausted), http.StatusServiceUnavailable, SearchResultWorkBudget},
		{"other service unavailable", "event index unavailable", ErrEventIndexUnavailable, http.StatusServiceUnavailable, SearchResultOther},
		{"same text without type", "query failed", errors.New(store.ErrQueryWorkExhausted.Error()), http.StatusInternalServerError, SearchResultOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &testEventSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}, openErr: tc.err}
			var routes []SearchRoute
			var results []SearchResult
			a := NewWithPageSourceAndQueryResources(source, nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits(),
				func(route SearchRoute, result SearchResult, _ time.Duration) {
					routes = append(routes, route)
					results = append(results, result)
				})
			closeRetirementTestAPI(t, a)
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
			assertQueryRejection(t, out, tc.code, tc.message)
			if len(results) != 1 || results[0] != tc.result || routes[0] != SearchRouteEvents {
				t.Fatalf("observations = %v %v, want one events/%s", routes, results, tc.result)
			}
		})
	}
}

func TestSearchObservationPreservesCursorFlushAndRetirement(t *testing.T) {
	var results []SearchResult
	a := NewWithPageSourceAndQueryResources(captureFixtureSource(), nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits(),
		func(_ SearchRoute, result SearchResult, _ time.Duration) { results = append(results, result) })
	closeRetirementTestAPI(t, a)
	flushed := false
	w := &openingWriter{
		ResponseRecorder: httptest.NewRecorder(),
		flush: func() error {
			flushed = true
			return nil
		},
	}
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, queryBounds+"&page=1&limit=1", nil))
	token := w.Header().Get("Bog-Next-Cursor")
	if !flushed || token == "" || w.writes != 1 || len(results) != 1 || results[0] != SearchResultMatch {
		t.Fatalf("opening flushed=%t, cursor present=%t, writes=%d, observations=%v", flushed, token != "", w.writes, results)
	}
	for range 2 {
		out := httptest.NewRecorder()
		a.ServeHTTP(out, httptest.NewRequest(http.MethodDelete, "/query?cursor="+token, nil))
		if out.Code != http.StatusNoContent || out.Body.Len() != 0 || len(results) != 1 {
			t.Fatalf("retirement = %d %q, observations=%v", out.Code, out.Body, results)
		}
	}
	assertQueryRejection(t, requestCapturePage(a, "&cursor="+token), http.StatusGone, "query capture expired")
	if len(results) != 2 || results[1] != SearchResultOther {
		t.Fatalf("observations after resume = %v", results)
	}
}

func TestSearchObservationOpeningDelivery(t *testing.T) {
	for _, tc := range []struct {
		name       string
		flushErr   error
		writeErr   error
		shortWrite bool
		wantWrites int
		cursorLive bool
		result     SearchResult
	}{
		{name: "headers unsent", flushErr: fmt.Errorf("flush: %w", ErrQueryHeadersUnsent), result: SearchResultOther},
		{name: "ambiguous flush failure", flushErr: io.ErrClosedPipe, cursorLive: true, result: SearchResultOther},
		{name: "flush unsupported", flushErr: http.ErrNotSupported, wantWrites: 1, cursorLive: true, result: SearchResultMatch},
		{name: "short write without error", shortWrite: true, wantWrites: 1, cursorLive: true, result: SearchResultOther},
		{name: "write error", writeErr: io.ErrClosedPipe, wantWrites: 1, cursorLive: true, result: SearchResultOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var results []SearchResult
			a := NewWithPageSourceAndQueryResources(captureFixtureSource(), nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits(),
				func(_ SearchRoute, result SearchResult, _ time.Duration) { results = append(results, result) })
			closeRetirementTestAPI(t, a)
			recorder := httptest.NewRecorder()
			w := &openingWriter{ResponseRecorder: recorder, writeErr: tc.writeErr, flush: func() error { return tc.flushErr }}
			var writer http.ResponseWriter = w
			if tc.shortWrite {
				writer = shortSearchWriter{w}
			}
			a.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, queryBounds+"&page=1&limit=1", nil))
			token := w.Header().Get("Bog-Next-Cursor")
			if w.Code != http.StatusOK || token == "" || w.writes != tc.wantWrites || len(results) != 1 || results[0] != tc.result {
				t.Fatalf("opening status=%d, cursor present=%t, writes=%d, observations=%v, want %d writes and %s", w.Code, token != "", w.writes, results, tc.wantWrites, tc.result)
			}
			if tc.shortWrite && (recorder.Body.Len() == 0 || recorder.Header().Get("Content-Length") != fmt.Sprint(recorder.Body.Len()+1)) {
				t.Fatalf("short body = %q, Content-Length = %q", recorder.Body, recorder.Header().Get("Content-Length"))
			}
			out := requestCapturePage(a, "&cursor="+token)
			if tc.cursorLive {
				assertRetirementTerminalPage(t, out)
			} else {
				assertQueryRejection(t, out, http.StatusGone, "query capture expired")
			}
		})
	}
}

type shortSearchWriter struct{ *openingWriter }

func (w shortSearchWriter) Write(p []byte) (int, error) {
	return w.openingWriter.Write(p[:len(p)-1])
}
