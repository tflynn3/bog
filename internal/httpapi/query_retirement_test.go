package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

func closeRetirementTestAPI(t *testing.T, a *API) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), admissionWaitTimeout)
		defer cancel()
		if err := a.Close(ctx); err != nil {
			t.Errorf("close API: %v", err)
		}
	})
}

func deleteQueryCapture(h http.Handler, token string) *httptest.ResponseRecorder {
	path := "/query"
	if token != "" {
		path += "?cursor=" + url.QueryEscape(token)
	}
	out := httptest.NewRecorder()
	h.ServeHTTP(out, httptest.NewRequest(http.MethodDelete, path, nil))
	return out
}

func assertQueryRetired(t *testing.T, out *httptest.ResponseRecorder) {
	t.Helper()
	if out.Code != http.StatusNoContent || out.Body.Len() != 0 || out.Header().Get("Bog-Next-Cursor") != "" {
		t.Fatalf("retirement: status=%d headers=%v body=%q", out.Code, out.Header(), out.Body.String())
	}
}

func TestQueryRetirementRejectsInvalidTokens(t *testing.T) {
	source := captureFixtureSource()
	a := NewWithPageSource(source, nil, 4096, 1, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, a)
	foreign := NewWithPageSource(captureFixtureSource(), nil, 4096, 1, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, foreign)

	token := issueCapture(t, a)
	foreignToken := issueCapture(t, foreign) // Same capture number, different signing key.
	tampered := []byte(token)
	tampered[16] = 'A'
	if tampered[16] == token[16] {
		tampered[16] = 'B'
	}
	for _, tc := range []struct {
		name, token string
	}{
		{"missing", ""},
		{"short", token[:len(token)-1]},
		{"invalid encoding", "!" + token[1:]},
		{"tampered", string(tampered)},
		{"foreign issuer", foreignToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertQueryRejection(t, deleteQueryCapture(a, tc.token), http.StatusBadRequest, "invalid cursor")
			if got := source.releases.Load(); got != 0 {
				t.Fatalf("invalid token caused %d releases", got)
			}
			assertRetirementTerminalPage(t, requestCapturePage(a, "&cursor="+token))
		})
	}
	for _, tc := range []struct {
		name, path string
	}{
		{"missing cursor with bounds", "/query?start=2025-03-14T12%3A00%3A00.000000000Z&end=2025-03-14T12%3A00%3A00.000000005Z"},
		{"malformed cursor with search parameters", queryBounds + "&cursor=bad&page=1&limit=1&contains=ignored"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequest(http.MethodDelete, tc.path, nil))
			assertQueryRejection(t, out, http.StatusBadRequest, "invalid cursor")
		})
	}
	out := httptest.NewRecorder()
	a.ServeHTTP(out, httptest.NewRequest(http.MethodDelete, queryBounds+"&cursor="+url.QueryEscape(token)+"&contains=wrong&page=invalid&limit=invalid", nil))
	assertQueryRetired(t, out)
}

func assertRetirementTerminalPage(t *testing.T, out *httptest.ResponseRecorder) {
	t.Helper()
	want := jsonRow(t, store.Row{TS: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), Line: "second"})
	if next := assertRetainedPage(t, out, want); next != "" {
		t.Fatalf("terminal page returned next cursor %q", next)
	}
}

func TestQueryRetirementReclaimsOneSlotAtCapacity(t *testing.T) {
	source := captureFixtureSource()
	a := NewWithPageSourceAndQueryResources(source, nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	cursors := make(map[string]bool, maxQueryCaptures+1)
	open := func() string {
		t.Helper()
		token := issueCapture(t, a)
		if cursors[token] {
			t.Fatal("opening returned a duplicate cursor")
		}
		cursors[token] = true
		return token
	}
	assertExhausted := func() {
		t.Helper()
		assertQueryRejection(t, requestCapturePage(a, "&page=1&limit=1"), http.StatusServiceUnavailable, "query capacity exhausted")
	}
	token, other := open(), open()
	for range maxQueryCaptures - 2 {
		open()
	}
	assertExhausted()

	path := "&cursor=" + token
	for range 2 {
		assertRetirementTerminalPage(t, requestCapturePage(a, path))
	}
	assertExhausted()
	if got := source.releases.Load(); got != 0 {
		t.Fatalf("terminal requests caused %d releases", got)
	}
	assertQueryRetired(t, deleteQueryCapture(a, token))
	assertQueryRejection(t, requestCapturePage(a, path), http.StatusGone, "query capture expired")
	replacement := open()
	assertQueryRetired(t, deleteQueryCapture(a, token))
	assertExhausted()
	if got := source.releases.Load(); got != 1 {
		t.Fatalf("retirement left %d releases, want 1", got)
	}
	assertRetirementTerminalPage(t, requestCapturePage(a, "&cursor="+other))
	assertRetirementTerminalPage(t, requestCapturePage(a, "&cursor="+replacement))
}

func TestQueryRetirementBypassesOccupiedGETAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &blockingReplaySource{
			trackedPageSource: captureFixtureSource(),
			entered:           make(chan struct{}),
			proceed:           make(chan struct{}),
		}
		a := NewWithPageSource(source, nil, 4096, 1, DefaultQueryWorkBudget)
		closeRetirementTestAPI(t, a)
		token := issueCapture(t, a)
		path := "&cursor=" + token
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		source.block.Store(true)
		result := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, queryBounds+path, nil))
			result <- out
		}()
		waitForAdmission(t, source.entered, "resume to occupy GET admission")
		assertQueryRejection(t, requestCapturePage(a, path), http.StatusServiceUnavailable, "query capacity exhausted")
		assertQueryRetired(t, deleteQueryCapture(a, token))
		if got := source.releases.Load(); got != 0 {
			t.Fatalf("retirement caused %d releases during admitted resume", got)
		}

		close(source.proceed)
		assertRetirementTerminalPage(t, waitForAdmission(t, result, "admitted resume to finish"))
		assertQueryRejection(t, requestCapturePage(a, path), http.StatusGone, "query capture expired")
	})
}

func TestLegacyRetirementAuthenticatesExpiredCursor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		newLegacy := func() *API {
			a := NewWithQueryLimits(captureFixtureSource().store, nil, 4096, 1, DefaultQueryWorkBudget).(*API)
			closeRetirementTestAPI(t, a)
			return a
		}
		a, foreign := newLegacy(), newLegacy()
		token := issueCapture(t, a)
		foreignToken := issueCapture(t, foreign)
		path := "&cursor=" + token
		assertRetirementTerminalPage(t, requestCapturePage(a, path))
		time.Sleep(queryCaptureLifetime)
		synctest.Wait()

		assertQueryRejection(t, requestCapturePage(a, path), http.StatusGone, "query capture expired")
		assertQueryRejection(t, requestCapturePage(a, path+"&contains=wrong"), http.StatusBadRequest, "invalid cursor")
		tampered := []byte(token)
		tampered[len(tampered)/2] = 'A'
		if string(tampered) == token {
			tampered[len(tampered)/2] = 'B'
		}
		for _, invalid := range []string{foreignToken, string(tampered), token + "A"} {
			if err := a.RetireQueryCapture(invalid); !errors.Is(err, store.ErrInvalidQueryCursor) {
				t.Fatalf("retiring invalid cursor returned %v", err)
			}
		}
		for range 2 {
			if err := a.RetireQueryCapture(token); err != nil {
				t.Fatalf("retire expired cursor: %v", err)
			}
		}
	})
}

func TestRetireQueryCaptureDrainsAdmittedResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &blockingReplaySource{
			trackedPageSource: captureFixtureSource(),
			entered:           make(chan struct{}),
			proceed:           make(chan struct{}),
		}
		a := NewWithPageSource(source, nil, 4096, 2, DefaultQueryWorkBudget)
		closeRetirementTestAPI(t, a)
		token := issueCapture(t, a)
		path := "&cursor=" + token
		for range maxQueryCaptures - 1 {
			issueCapture(t, a)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		source.block.Store(true)
		result := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			out := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(ctx, http.MethodGet, queryBounds+path, nil)
			a.ServeHTTP(out, r)
			result <- out
		}()
		waitForAdmission(t, source.entered, "admitted resume")
		for range 2 {
			if err := a.RetireQueryCapture(token); err != nil {
				t.Fatal(err)
			}
		}
		assertQueryRejection(t, requestCapturePage(a, path), http.StatusGone, "query capture expired")
		assertQueryRejection(t, requestCapturePage(a, "&page=1"), http.StatusServiceUnavailable, "query capacity exhausted")
		if got := source.releases.Load(); got != 0 {
			t.Fatalf("retirement caused %d releases during admitted resume", got)
		}

		close(source.proceed)
		assertRetirementTerminalPage(t, waitForAdmission(t, result, "admitted resume to finish"))
		if got := source.releases.Load(); got != 1 {
			t.Fatalf("resume drain left %d releases, want 1", got)
		}
		issueCapture(t, a)
	})
}

func TestQueryRetirementReturnsIdleReleaseError(t *testing.T) {
	source := captureFixtureSource()
	source.closeErr = errors.New("release failed")
	a := NewWithPageSource(source, nil, 4096, 1, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, a)
	token := issueCapture(t, a)
	assertQueryRejection(t, deleteQueryCapture(a, token), http.StatusInternalServerError, source.closeErr.Error())
	assertQueryRetired(t, deleteQueryCapture(a, token))
	assertQueryRejection(t, requestCapturePage(a, "&cursor="+token), http.StatusGone, "query capture expired")
	if got := source.releases.Load(); got != 1 {
		t.Fatalf("retirement left %d releases, want 1", got)
	}
}
