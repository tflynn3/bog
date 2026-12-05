package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

type queryBackend struct {
	name   string
	newAPI func(*testing.T, *store.Store, int, uint64) *API
}

var queryBackends = []queryBackend{
	{"legacy", func(t *testing.T, s *store.Store, bytes int, work uint64) *API {
		t.Helper()
		handler := NewWithQueryLimits(s, nil, bytes, 2, work)
		a, ok := handler.(*API)
		if !ok {
			t.Fatalf("legacy handler %T does not expose query lifecycle controls", handler)
		}
		return a
	}},
	{"retained", func(_ *testing.T, s *store.Store, bytes int, work uint64) *API {
		return NewWithPageSource(&legacyPageSource{store: s}, nil, bytes, 2, work)
	}},
}

type openingWriter struct {
	*httptest.ResponseRecorder
	flush    func() error
	writeErr error
	writes   int
}

func (w *openingWriter) FlushError() error { return w.flush() }

func (w *openingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return w.ResponseRecorder.Write(p)
}

func TestOrdinaryQueryHoldsCaptureAndBytesThroughFlush(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "delivered"},
		{name: "transport failed", err: io.ErrClosedPipe},
		{name: "writer without flush", err: http.ErrNotSupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := newResourcePageSource()
			source.transient = true
			a := NewWithPageSourceAndQueryResources(source, nil, 512, 1, 32768,
				QueryResourceLimits{512, fixtureScanBytes, 0})
			closeRetirementTestAPI(t, a)
			want := jsonRow(t, source.rows[0].Row)
			w := &openingWriter{ResponseRecorder: httptest.NewRecorder()}
			var flushed bool
			w.flush = func() error {
				flushed = true
				assertRetainedPage(t, w.ResponseRecorder, want)
				r := a.initResources()
				if r.scan.used != 0 || r.response.used != uint64(len(want)) || source.pinned() != 1 {
					t.Fatalf("during flush: scan=%d response=%d pins=%d", r.scan.used, r.response.used, source.pinned())
				}
				return tc.err
			}
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, queryBounds+"&limit=1", nil))
			if !flushed || source.pinned() != 0 || source.releases.Load() != 1 || a.initResources().response.used != 0 {
				t.Fatalf("after flush: flushed=%t pins=%d releases=%d response=%d",
					flushed, source.pinned(), source.releases.Load(), a.initResources().response.used)
			}
		})
	}
}

func TestOpeningCaptureDeliveryOutcome(t *testing.T) {
	for _, backend := range queryBackends {
		t.Run(backend.name, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				flushErr error
				writes   int
				live     bool
			}{
				{"confirmed headers unsent", errors.Join(ErrQueryHeadersUnsent, io.ErrClosedPipe), 0, false},
				{"ambiguous header failure", io.ErrClosedPipe, 0, true},
				{"failed body after header flush", nil, 1, true},
				{"failed body without flush support", http.ErrNotSupported, 1, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					a := backend.newAPI(t, captureFixtureSource().store, 4096, DefaultQueryWorkBudget)
					closeRetirementTestAPI(t, a)
					w := &openingWriter{
						ResponseRecorder: httptest.NewRecorder(), writeErr: io.ErrShortWrite,
						flush: func() error { return tc.flushErr },
					}
					a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, queryBounds+"&page=1&limit=1", nil))
					token := w.Header().Get("Bog-Next-Cursor")
					if w.writes != tc.writes || token == "" {
						t.Fatalf("opening wrote %d records, want %d, cursor present=%t", w.writes, tc.writes, token != "")
					}
					for range 2 {
						out := requestCapturePage(a, "&cursor="+token)
						if tc.live {
							assertRetirementTerminalPage(t, out)
						} else {
							assertQueryRejection(t, out, http.StatusGone, "query capture expired")
						}
					}
				})
			}
		})
	}
}

type deliveryScan struct {
	after PagePosition
	limit int
}

type replayOpeningSource struct {
	*resourcePageSource
	replay       bool
	short        bool
	openingBytes uint64
	beforeScan   func(PageRequest) error
	afterOpening func()
	scans        []deliveryScan
}

func (s *replayOpeningSource) CanReplayOpeningScan() bool { return s.replay }

func (s *replayOpeningSource) PageScanBytes(req PageRequest) uint64 {
	if req.Capture == "" && req.Limit == maxQueryLimit && s.openingBytes != 0 {
		return s.openingBytes
	}
	return max(s.resourcePageSource.PageScanBytes(req), uint64(len(s.rows))*2*64)
}

func (s *replayOpeningSource) Page(ctx context.Context, req PageRequest, work *store.QueryWork) (PageResult, error) {
	s.scans = append(s.scans, deliveryScan{req.After, req.Limit})
	if s.beforeScan != nil {
		if err := s.beforeScan(req); err != nil {
			return PageResult{}, err
		}
	}
	if s.short && req.After == "" {
		req.Limit = min(2, req.Limit)
	}
	result, err := s.resourcePageSource.Page(ctx, req, work)
	if err == nil && req.Capture == "" && s.afterOpening != nil {
		s.afterOpening()
	}
	return result, err
}

func TestRetainedOpeningReadAheadAdmission(t *testing.T) {
	wide := deliveryScan{"", maxQueryLimit}
	narrow := deliveryScan{"", 1}
	suffix := deliveryScan{"1", maxQueryLimit}
	for _, tc := range []struct {
		name         string
		replay       bool
		openingBytes uint64
		pinnedBytes  uint64
		work         uint64
		openingScans []deliveryScan
		resumeScan   deliveryScan
	}{
		{"admitted", true, fixtureScanBytes, 0, 4096, []deliveryScan{wide}, wide},
		{"source declines", false, fixtureScanBytes, 0, 4096, []deliveryScan{narrow, suffix}, suffix},
		{"scan admission refused", true, fixtureScanBytes + 1, 0, 4096, []deliveryScan{narrow, suffix}, suffix},
		{"pinned scan growth refused", true, fixtureScanBytes, fixtureScanBytes + 1, 4096, []deliveryScan{wide, narrow, suffix}, suffix},
		{"small work budget", true, fixtureScanBytes, 0, 512, []deliveryScan{narrow, suffix}, suffix},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &replayOpeningSource{resourcePageSource: newResourcePageSource(), replay: tc.replay, openingBytes: tc.openingBytes}
			source.beforeScan = func(req PageRequest) error {
				if req.ScanBytes != fixtureScanBytes {
					t.Fatalf("scan limit %d: reserved %d bytes, want %d", req.Limit, req.ScanBytes, fixtureScanBytes)
				}
				if req.Capture == "" && req.Limit == maxQueryLimit && tc.pinnedBytes != 0 {
					return errors.Join(req.GrowScan(tc.pinnedBytes))
				}
				return nil
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 512, 1, tc.work,
				QueryResourceLimits{ResponseBytes: 512, ScanBytes: fixtureScanBytes, Captures: 1})
			closeRetirementTestAPI(t, a)
			first := requestCapturePage(a, "&page=1&limit=1")
			token := assertRetainedPage(t, first, jsonRow(t, source.rows[0].Row))
			if token == "" || !slices.Equal(source.scans, tc.openingScans) {
				t.Fatalf("opening cursor present=%t, scans=%+v, want %+v", token != "", source.scans, tc.openingScans)
			}
			for range 2 {
				source.scans = nil
				out := requestCapturePage(a, "&limit=2&cursor="+token)
				last := assertRetainedPage(t, out, jsonRow(t, source.rows[1].Row)+jsonRow(t, source.rows[2].Row))
				if last != "" || !slices.Equal(source.scans, []deliveryScan{tc.resumeScan}) {
					t.Fatalf("terminal cursor=%q, scans=%+v, want %+v", last, source.scans, tc.resumeScan)
				}
			}
			if err := a.RetireQueryCapture(token); err != nil {
				t.Fatal(err)
			}
			assertQueryRejection(t, requestCapturePage(a, "&cursor="+token), http.StatusGone, "query capture expired")
			if source.pinned() != 0 || source.releases.Load() != 1 {
				t.Fatalf("retirement left %d pins after %d releases", source.pinned(), source.releases.Load())
			}
		})
	}
}

func TestRetainedOpeningReadAheadContinuesAtScanBoundary(t *testing.T) {
	source := &replayOpeningSource{resourcePageSource: newResourcePageSource(), replay: true}
	stamp := source.rows[0].Row.TS
	source.rows = make([]PageRow, maxQueryLimit+2)
	for i := range source.rows {
		position := strconv.Itoa(i + 1)
		source.rows[i] = PageRow{Row: store.Row{TS: stamp, Line: "tied row " + position}, Position: PagePosition(position)}
	}
	a := NewWithPageSource(source, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, a)
	body := func(start, end int) string {
		var out strings.Builder
		for _, row := range source.rows[start:end] {
			out.WriteString(jsonRow(t, row.Row))
		}
		return out.String()
	}
	wantScans := []deliveryScan{{"", maxQueryLimit}, {PagePosition(strconv.Itoa(maxQueryLimit)), maxQueryLimit}}
	first := requestCapturePage(a, "&page=1&limit=2")
	token := assertRetainedPage(t, first, body(0, 2))
	if token == "" || !slices.Equal(source.scans, wantScans) {
		t.Fatalf("opening cursor present=%t, scans=%+v, want %+v", token != "", source.scans, wantScans)
	}
	source.scans = nil
	middle := requestCapturePage(a, "&limit=999&cursor="+token)
	token = assertRetainedPage(t, middle, body(2, maxQueryLimit+1))
	if token == "" || !slices.Equal(source.scans, wantScans) {
		t.Fatalf("crossing cursor present=%t, scans=%+v, want %+v", token != "", source.scans, wantScans)
	}
	for range 2 {
		source.scans = nil
		last := requestCapturePage(a, "&limit=1&cursor="+token)
		if next := assertRetainedPage(t, last, body(maxQueryLimit+1, len(source.rows))); next != "" || !slices.Equal(source.scans, wantScans[1:]) {
			t.Fatalf("terminal cursor=%q, scans=%+v, want %+v", next, source.scans, wantScans[1:])
		}
	}
}

func TestRetainedOpeningReadAheadCertifiesOversizedMatch(t *testing.T) {
	source := &replayOpeningSource{resourcePageSource: newResourcePageSource(), replay: true, short: true}
	const capBytes = 128
	a := NewWithPageSource(source, nil, capBytes, 1, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, a)
	first := requestCapturePage(a, "&page=1&limit=1")
	token := assertRetainedPage(t, first, jsonRow(t, source.rows[0].Row))
	wantScans := []deliveryScan{{"", maxQueryLimit}}
	if token == "" || !slices.Equal(source.scans, wantScans) {
		t.Fatalf("opening cursor present=%t, scans=%+v, want %+v", token != "", source.scans, wantScans)
	}
	message := fmt.Sprintf("query record exceeds response byte limit (cap %d bytes, requires %d bytes)", capBytes, len(jsonRow(t, source.rows[1].Row)))
	for _, limit := range []string{"1", "1000"} {
		source.scans = nil
		assertQueryRejection(t, requestCapturePage(a, "&limit="+limit+"&cursor="+token), http.StatusUnprocessableEntity, message)
		if !slices.Equal(source.scans, wantScans) {
			t.Fatalf("oversized match replay scanned %+v, want %+v", source.scans, wantScans)
		}
	}
}

func TestRetainedOpeningReadAheadFailurePublishesNothing(t *testing.T) {
	readErr := errors.New("read failed")
	for _, tc := range []struct {
		name         string
		short        bool
		scanErr      error
		cancel       bool
		work         uint64
		wantStatus   int
		wantMessage  string
		wantScans    []deliveryScan
		wantReleases int32
	}{
		{"opening read fails", false, readErr, false, DefaultQueryWorkBudget, http.StatusInternalServerError,
			"query failed", []deliveryScan{{"", maxQueryLimit}}, 0},
		{"admission and cleanup fail", false, errors.Join(ErrQueryScanCapacityExhausted, readErr), false, DefaultQueryWorkBudget, http.StatusServiceUnavailable,
			"query scan capacity exhausted", []deliveryScan{{"", maxQueryLimit}}, 0},
		{"certification read fails", true, readErr, false, DefaultQueryWorkBudget, http.StatusInternalServerError,
			"query failed", []deliveryScan{{"", maxQueryLimit}, {"2", maxQueryLimit}}, 1},
		{"cancel after capture", false, nil, true, DefaultQueryWorkBudget, http.StatusRequestTimeout,
			"request cancelled", []deliveryScan{{"", maxQueryLimit}}, 1},
		{"certification spends remaining work", false, nil, false, maxQueryLimit, http.StatusServiceUnavailable,
			"query work budget exhausted", []deliveryScan{{"", maxQueryLimit}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			source := &replayOpeningSource{resourcePageSource: newResourcePageSource(), replay: true, short: tc.short}
			source.beforeScan = func(req PageRequest) error {
				if !tc.short || req.Capture != "" {
					return tc.scanErr
				}
				return nil
			}
			if tc.cancel {
				source.afterOpening = cancel
			}
			if tc.work == maxQueryLimit {
				source.rows[1].Row.Line = strings.Repeat("x", maxQueryLimit)
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 512, 1, tc.work,
				QueryResourceLimits{ResponseBytes: 512, ScanBytes: fixtureScanBytes, Captures: 1})
			closeRetirementTestAPI(t, a)
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, queryBounds+"&page=1&limit=1", nil))
			assertQueryRejection(t, out, tc.wantStatus, tc.wantMessage)
			if !slices.Equal(source.scans, tc.wantScans) || source.pinned() != 0 || source.releases.Load() != tc.wantReleases ||
				a.initResources().scan.used != 0 || a.initResources().response.used != 0 {
				t.Fatalf("scans=%+v, pins=%d, releases=%d, scan bytes=%d, response bytes=%d",
					source.scans, source.pinned(), source.releases.Load(), a.initResources().scan.used, a.initResources().response.used)
			}
		})
	}
}

func TestOpeningDeliveryRacesRetirementAndClose(t *testing.T) {
	for _, backend := range queryBackends {
		t.Run(backend.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := backend.newAPI(t, captureFixtureSource().store, 4096, DefaultQueryWorkBudget)
				closeRetirementTestAPI(t, a)
				header := make(chan string, 1)
				proceed, done := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(proceed) })
				defer unblock()
				w := &openingWriter{ResponseRecorder: httptest.NewRecorder()}
				w.flush = func() error {
					header <- w.Header().Get("Bog-Next-Cursor")
					<-proceed
					return nil
				}
				go func() {
					defer close(done)
					a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, queryBounds+"&page=1&limit=1", nil))
				}()
				token := waitForAdmission(t, header, "opening headers")
				if token == "" {
					t.Fatal("opening omitted its cursor")
				}
				retired, closed := make(chan error, 1), make(chan error, 1)
				go func() { retired <- a.RetireQueryCapture(token) }()
				go func() {
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					closed <- a.Close(ctx)
				}()
				if err := waitForAdmission(t, retired, "retirement"); err != nil {
					t.Fatal(err)
				}
				if err := waitForAdmission(t, closed, "close deadline"); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("close during opening delivery: %v", err)
				}
				assertQueryRejection(t, requestCapturePage(a, "&cursor="+token), http.StatusGone, "query capture expired")
				assertQueryRejection(t, requestCapturePage(a, "&page=1"), http.StatusServiceUnavailable, "query capacity exhausted")
				unblock()
				waitForAdmission(t, done, "opening to finish delivery")
				first := store.Row{TS: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), Line: "first"}
				assertRetainedPage(t, w.ResponseRecorder, jsonRow(t, first))
				if err := a.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := a.RetireQueryCapture(token); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

type blockingReleaseSource struct {
	*trackedPageSource
	entered chan struct{}
	proceed chan struct{}
}

func (s *blockingReleaseSource) Release(id string) error {
	close(s.entered)
	<-s.proceed
	return s.trackedPageSource.Release(id)
}

func TestCloseDeadlineCoversPendingSourceRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &blockingReleaseSource{
			trackedPageSource: captureFixtureSource(),
			entered:           make(chan struct{}),
			proceed:           make(chan struct{}),
		}
		source.closeErr = errors.New("release failed")
		a := NewWithPageSource(source, nil, 4096, 2, DefaultQueryWorkBudget)
		token := issueCapture(t, a)
		unblock := sync.OnceFunc(func() { close(source.proceed) })
		defer unblock()
		retired := make(chan error, 1)
		go func() { retired <- a.RetireQueryCapture(token) }()
		waitForAdmission(t, source.entered, "source release")

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := a.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("close during source release: %v", err)
		}
		assertQueryRejection(t, requestCapturePage(a, "&cursor="+token), http.StatusGone, "query capture expired")
		if err := a.RetireQueryCapture(token); err != nil {
			t.Fatalf("repeat retirement during source release: %v", err)
		}
		unblock()
		if err := waitForAdmission(t, retired, "retirement to return"); !errors.Is(err, source.closeErr) {
			t.Fatalf("retirement release error: %v", err)
		}
		if err := a.Close(t.Context()); !errors.Is(err, source.closeErr) {
			t.Fatalf("close release error: %v", err)
		}
		if got := source.releases.Load(); got != 1 {
			t.Fatalf("released %d captures, want one", got)
		}
	})
}
