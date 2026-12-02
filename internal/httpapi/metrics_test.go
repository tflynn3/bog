package httpapi

import (
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
		a := NewWithPageSourceAndQueryResources(source, nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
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
		samples := scrapeTestMetrics(t, a)
		requireMetric(t, samples, `bog_search_duration_seconds_count{route="query",result="other"}`, 1)
		requireMetric(t, samples, `bog_search_duration_seconds_count{route="events",result="empty"}`, 0)
		time.Sleep(50 * time.Millisecond)
		unblock()
		waitForAdmission(t, done, "event search to finish")
		samples = scrapeTestMetrics(t, a)
		requireMetric(t, samples, `bog_search_duration_seconds_count{route="query",result="other"}`, 1)
		requireMetric(t, samples, `bog_search_duration_seconds_count{route="events",result="empty"}`, 1)
		requireMetric(t, samples, `bog_search_duration_seconds_sum{route="events",result="empty"}`, 0.05)
		if out.Code != http.StatusOK || out.Body.Len() != 0 || source.closed != 1 {
			t.Fatalf("event response = %d %q, capture close calls = %d", out.Code, out.Body, source.closed)
		}
	})
}

func TestSearchObservationUsesTypedWorkError(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		err           error
		code          int
		result        searchResult
	}{
		{"wrapped work budget", "query work budget exhausted", fmt.Errorf("scan: %w", store.ErrQueryWorkExhausted), http.StatusServiceUnavailable, searchResultWorkBudget},
		{"other service unavailable", "event index unavailable", ErrEventIndexUnavailable, http.StatusServiceUnavailable, searchResultOther},
		{"same text without type", "query failed", errors.New(store.ErrQueryWorkExhausted.Error()), http.StatusInternalServerError, searchResultOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &testEventSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}, openErr: tc.err}
			a := NewWithPageSourceAndQueryResources(source, nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
			closeRetirementTestAPI(t, a)
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
			assertQueryRejection(t, out, tc.code, tc.message)
			requireSearchCounts(t, a, map[string]float64{searchLabels(searchRouteEvents, tc.result): 1})
		})
	}
}

func TestSearchObservationPreservesCursorFlushAndRetirement(t *testing.T) {
	a := NewWithPageSourceAndQueryResources(captureFixtureSource(), nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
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
	if !flushed || token == "" || w.writes != 1 {
		t.Fatalf("opening flushed=%t, cursor present=%t, writes=%d", flushed, token != "", w.writes)
	}
	counts := map[string]float64{searchLabels(searchRouteQuery, searchResultMatch): 1}
	requireSearchCounts(t, a, counts)
	for range 2 {
		out := httptest.NewRecorder()
		a.ServeHTTP(out, httptest.NewRequest(http.MethodDelete, "/query?cursor="+token, nil))
		if out.Code != http.StatusNoContent || out.Body.Len() != 0 {
			t.Fatalf("retirement = %d %q", out.Code, out.Body)
		}
	}
	requireSearchCounts(t, a, counts)
	assertQueryRejection(t, requestCapturePage(a, "&cursor="+token), http.StatusGone, "query capture expired")
	counts[searchLabels(searchRouteQuery, searchResultOther)] = 1
	requireSearchCounts(t, a, counts)
}

func TestSearchObservationOpeningDelivery(t *testing.T) {
	for _, tc := range []struct {
		name       string
		flushErr   error
		writeErr   error
		shortWrite bool
		wantWrites int
		cursorLive bool
		result     searchResult
	}{
		{name: "headers unsent", flushErr: fmt.Errorf("flush: %w", ErrQueryHeadersUnsent), result: searchResultOther},
		{name: "ambiguous flush failure", flushErr: io.ErrClosedPipe, cursorLive: true, result: searchResultOther},
		{name: "flush unsupported", flushErr: http.ErrNotSupported, wantWrites: 1, cursorLive: true, result: searchResultMatch},
		{name: "short write without error", shortWrite: true, wantWrites: 1, cursorLive: true, result: searchResultOther},
		{name: "write error", writeErr: io.ErrClosedPipe, wantWrites: 1, cursorLive: true, result: searchResultOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := NewWithPageSourceAndQueryResources(captureFixtureSource(), nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
			closeRetirementTestAPI(t, a)
			recorder := httptest.NewRecorder()
			w := &openingWriter{ResponseRecorder: recorder, writeErr: tc.writeErr, flush: func() error { return tc.flushErr }}
			var writer http.ResponseWriter = w
			if tc.shortWrite {
				writer = shortSearchWriter{w}
			}
			a.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, queryBounds+"&page=1&limit=1", nil))
			token := w.Header().Get("Bog-Next-Cursor")
			if w.Code != http.StatusOK || token == "" || w.writes != tc.wantWrites {
				t.Fatalf("opening status=%d, cursor present=%t, writes=%d, want %d writes", w.Code, token != "", w.writes, tc.wantWrites)
			}
			requireSearchCounts(t, a, map[string]float64{searchLabels(searchRouteQuery, tc.result): 1})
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

func TestMetricsMethodsAndMeasurements(t *testing.T) {
	a := new(API)
	h := a.MetricsHandler(func() MetricsGauges {
		t.Fatal("non-GET requested gauge measurements")
		return MetricsGauges{}
	})
	for _, method := range []string{http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions, http.MethodPatch, http.MethodTrace, "UNKNOWN"} {
		out := httptest.NewRecorder()
		h.ServeHTTP(out, httptest.NewRequest(method, "/metrics", nil))
		if out.Code != http.StatusMethodNotAllowed || out.Header().Get("Allow") != http.MethodGet || out.Body.Len() != 0 {
			t.Errorf("%s /metrics = %d %v %q", method, out.Code, out.Header(), out.Body)
		}
	}
	for _, tc := range []struct {
		name   string
		gauges MetricsGauges
		want   string
	}{
		{"available", MetricsGauges{WriteReady: true, FilesystemAvailableBytes: new(uint64(2048)), ProcessResidentMemoryBytes: new(uint64(8192)), MemoryBudgetBytes: 268435456},
			"# TYPE bog_write_ready gauge\nbog_write_ready 1\n# TYPE bog_write_disk_full gauge\nbog_write_disk_full 0\n" +
				"# TYPE bog_filesystem_available_bytes gauge\nbog_filesystem_available_bytes 2048\n" +
				"# TYPE bog_process_resident_memory_bytes gauge\nbog_process_resident_memory_bytes 8192\n"},
		{"full with unavailable RSS", MetricsGauges{WriteDiskFull: true, FilesystemAvailableBytes: new(uint64(0)), MemoryBudgetBytes: 268435456},
			"# TYPE bog_write_ready gauge\nbog_write_ready 0\n# TYPE bog_write_disk_full gauge\nbog_write_disk_full 1\n" +
				"# TYPE bog_filesystem_available_bytes gauge\nbog_filesystem_available_bytes 0\n"},
		{"unavailable filesystem with zero RSS", MetricsGauges{ProcessResidentMemoryBytes: new(uint64(0)), MemoryBudgetBytes: 268435456},
			"# TYPE bog_write_ready gauge\nbog_write_ready 0\n# TYPE bog_write_disk_full gauge\nbog_write_disk_full 0\n" +
				"# TYPE bog_process_resident_memory_bytes gauge\nbog_process_resident_memory_bytes 0\n"},
		{"unavailable bytes", MetricsGauges{WriteDiskFull: true, MemoryBudgetBytes: 268435456},
			"# TYPE bog_write_ready gauge\nbog_write_ready 0\n# TYPE bog_write_disk_full gauge\nbog_write_disk_full 1\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			h := a.MetricsHandler(func() MetricsGauges {
				calls++
				return tc.gauges
			})
			out := httptest.NewRecorder()
			h.ServeHTTP(out, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			media, params, err := mime.ParseMediaType(out.Header().Get("Content-Type"))
			if err != nil || media != "application/openmetrics-text" || params["version"] != "1.0.0" || params["charset"] != "utf-8" {
				t.Fatalf("Content-Type = %q (%v)", out.Header().Get("Content-Type"), err)
			}
			metricsSamples(t, out)
			want := tc.want + "# TYPE bog_memory_budget_bytes gauge\nbog_memory_budget_bytes 268435456\n" +
				"# TYPE bog_pattern_query_raw_rows counter\nbog_pattern_query_raw_rows_total 0\n" +
				"# TYPE bog_pattern_query_full_blocks counter\nbog_pattern_query_full_blocks_total 0\n"
			gauges, _, ok := strings.Cut(out.Body.String(), "# TYPE bog_search_duration_seconds histogram\n")
			if !ok || gauges != want || calls != 1 {
				t.Fatalf("metrics prefix = %q, provider calls = %d, want %q and one call", gauges, calls, want)
			}
		})
	}
}

func TestPatternQueryCountersConcurrentScrapes(t *testing.T) {
	a := new(API)
	const workers, scans = 8, 1000
	var writers sync.WaitGroup
	defer writers.Wait()
	for range workers {
		writers.Go(func() {
			for range scans {
				var observer PatternQueryObserver
				observer.FullBlockUnpacked()
				observer.RawRowReconstructed()
				observer.RawRowReconstructed()
				a.patternQuery.add(&observer)
			}
		})
	}
	var previousRows, previousBlocks float64
	for range 30 {
		samples := scrapeTestMetrics(t, a)
		rows, blocks := samples["bog_pattern_query_raw_rows_total"], samples["bog_pattern_query_full_blocks_total"]
		if rows < previousRows || blocks < previousBlocks {
			t.Fatalf("counters fell from (%g, %g) to (%g, %g)", previousRows, previousBlocks, rows, blocks)
		}
		previousRows, previousBlocks = rows, blocks
	}
	writers.Wait()
	samples := scrapeTestMetrics(t, a)
	requireMetric(t, samples, "bog_pattern_query_raw_rows_total", 2*workers*scans)
	requireMetric(t, samples, "bog_pattern_query_full_blocks_total", workers*scans)
}

func searchLabels(route searchRoute, result searchResult) string {
	return fmt.Sprintf("route=%q,result=%q", route, result)
}

func requireSearchCounts(t *testing.T, a *API, want map[string]float64) {
	t.Helper()
	samples := scrapeTestMetrics(t, a)
	for _, route := range searchRoutes {
		for _, result := range searchResults {
			labels := searchLabels(route, result)
			requireMetric(t, samples, "bog_search_duration_seconds_count{"+labels+"}", want[labels])
		}
	}
}

func scrapeTestMetrics(t *testing.T, a *API) map[string]float64 {
	t.Helper()
	out := httptest.NewRecorder()
	a.MetricsHandler(func() MetricsGauges { return MetricsGauges{} })(out, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return metricsSamples(t, out)
}

func TestSearchHistogramBuckets(t *testing.T) {
	a := new(API)
	for _, bound := range []time.Duration{
		500 * time.Microsecond, time.Millisecond, 2 * time.Millisecond,
		10 * time.Millisecond, 100 * time.Millisecond, time.Second, 5 * time.Second,
	} {
		a.search.observe(searchRouteQuery, searchResultMatch, bound)
		a.search.observe(searchRouteQuery, searchResultMatch, bound+time.Nanosecond)
	}
	samples := scrapeTestMetrics(t, a)
	const bucket = `bog_search_duration_seconds_bucket{route="query",result="match",le=`
	for bound, count := range map[string]float64{
		"0.0005": 1, "0.001": 3, "0.002": 5, "0.01": 7, "0.1": 9, "1": 11, "5": 13, "+Inf": 14,
	} {
		requireMetric(t, samples, bucket+strconv.Quote(bound)+"}", count)
	}
}

func TestSearchHistogramConcurrentScrapes(t *testing.T) {
	a := new(API)
	const workers, iterations = 8, 1000
	var writers sync.WaitGroup
	defer writers.Wait()
	for range workers {
		writers.Go(func() {
			for range iterations {
				a.search.observe(searchRouteEvents, searchResultEmpty, 125*time.Millisecond)
			}
		})
	}
	check := func() float64 {
		t.Helper()
		samples := scrapeTestMetrics(t, a)
		const labels = `route="events",result="empty"`
		count := samples["bog_search_duration_seconds_count{"+labels+"}"]
		requireMetric(t, samples, "bog_search_duration_seconds_sum{"+labels+"}", count/8)
		for bound, want := range map[string]float64{
			"0.0005": 0, "0.001": 0, "0.002": 0, "0.01": 0, "0.1": 0, "1": count, "5": count, "+Inf": count,
		} {
			requireMetric(t, samples, "bog_search_duration_seconds_bucket{"+labels+",le="+strconv.Quote(bound)+"}", want)
		}
		return count
	}
	for range 30 {
		check()
	}
	writers.Wait()
	if got := check(); got != workers*iterations {
		t.Fatalf("total count = %g, want %d", got, workers*iterations)
	}
}

func metricsSamples(t *testing.T, out *httptest.ResponseRecorder) map[string]float64 {
	t.Helper()
	if out.Code != http.StatusOK || !strings.HasSuffix(out.Body.String(), "# EOF\n") {
		t.Fatalf("GET /metrics = %d %q", out.Code, out.Body)
	}
	samples := make(map[string]float64)
	for line := range strings.SplitSeq(out.Body.String(), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, _ := strings.Cut(line, " ")
		n, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatalf("invalid sample %q: %v", line, err)
		}
		if _, ok := samples[key]; ok {
			t.Fatalf("duplicate sample %q", key)
		}
		samples[key] = n
	}
	return samples
}

func requireMetric(t *testing.T, samples map[string]float64, name string, want float64) {
	t.Helper()
	if got, ok := samples[name]; !ok || got != want {
		t.Errorf("%s = %g, present=%t, want %g", name, got, ok, want)
	}
}
