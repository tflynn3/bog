package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"runtime/trace"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// MetricsGauges holds current write state and capacity readings. A nil byte
// measurement means it was unavailable at scrape time; a pointer to zero is
// a measured zero. The memory budget is a fixed service setting.
type MetricsGauges struct {
	WriteReady                 bool
	WriteDiskFull              bool
	FilesystemAvailableBytes   *uint64
	ProcessResidentMemoryBytes *uint64
	MemoryBudgetBytes          uint64
}

// MetricsGaugeProvider obtains a fresh gauge snapshot. It may be called concurrently.
type MetricsGaugeProvider func() MetricsGauges

// MetricsHandler serves OpenMetrics for this API and the supplied gauge provider.
func (a *API) MetricsHandler(gauges MetricsGaugeProvider) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		current := gauges()
		body := appendGauge(nil, "bog_write_ready", metricBool(current.WriteReady))
		body = appendGauge(body, "bog_write_disk_full", metricBool(current.WriteDiskFull))
		if current.FilesystemAvailableBytes != nil {
			body = appendGauge(body, "bog_filesystem_available_bytes", *current.FilesystemAvailableBytes)
		}
		if current.ProcessResidentMemoryBytes != nil {
			body = appendGauge(body, "bog_process_resident_memory_bytes", *current.ProcessResidentMemoryBytes)
		}
		body = appendGauge(body, "bog_memory_budget_bytes", current.MemoryBudgetBytes)
		if source, ok := a.captures.source.(PatternSource); ok {
			body = appendGauge(body, "bog_patterns_lag_rows", source.PatternLag())
		}
		body = a.patternQuery.appendMetrics(body)
		body = a.search.appendMetrics(body)
		body = append(body, "# EOF\n"...)
		w.Header().Set("Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}
}

func appendGauge(body []byte, name string, value uint64) []byte {
	return fmt.Appendf(body, "# TYPE %s gauge\n%s %d\n", name, name, value)
}

type patternQueryMetrics struct {
	rawRows, fullBlocks atomic.Uint64
}

func (m *patternQueryMetrics) add(work *PatternQueryObserver) {
	m.rawRows.Add(work.rawRows)
	m.fullBlocks.Add(work.fullBlocks)
}

func (m *patternQueryMetrics) appendMetrics(body []byte) []byte {
	body = appendCounter(body, "bog_pattern_query_raw_rows", m.rawRows.Load())
	return appendCounter(body, "bog_pattern_query_full_blocks", m.fullBlocks.Load())
}

func appendCounter(body []byte, name string, value uint64) []byte {
	return fmt.Appendf(body, "# TYPE %s counter\n%s_total %d\n", name, name, value)
}

func metricBool(value bool) uint64 {
	if value {
		return 1
	}
	return 0
}

// searchRoute identifies a registered search endpoint.
type searchRoute string

const (
	searchRouteQuery  searchRoute = "query"
	searchRouteEvents searchRoute = "events"
)

// searchResult classifies a completed search request.
type searchResult string

const (
	searchResultMatch      searchResult = "match"
	searchResultEmpty      searchResult = "empty"
	searchResultWorkBudget searchResult = "work_budget"
	searchResultOther      searchResult = "other"
)

func (a *API) observeSearch(route searchRoute, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		response := searchResponseWriter{ResponseWriter: w}
		dispatch := trace.StartRegion(r.Context(), "search.handler")
		next.ServeHTTP(&response, r)
		dispatch.End()
		a.search.observe(route, response.result(), time.Since(start))
	})
}

type searchResponseWriter struct {
	http.ResponseWriter
	status              int
	hasBody             bool
	deliveryFailed      bool
	workBudgetExhausted bool
}

func (w *searchResponseWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
}

func (w *searchResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.deliveryFailed = w.deliveryFailed || err != nil || n != len(p)
	w.hasBody = w.hasBody || n > 0
	return n, err
}

func (w *searchResponseWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	// Opening pages continue to the body when flushing is unsupported.
	if errors.Is(err, ErrQueryHeadersUnsent) || (err != nil && !errors.Is(err, http.ErrNotSupported)) {
		w.deliveryFailed = true
	}
	return err
}

func (w *searchResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *searchResponseWriter) result() searchResult {
	switch {
	case w.workBudgetExhausted:
		return searchResultWorkBudget
	case w.deliveryFailed:
		return searchResultOther
	case w.status != 0 && w.status != http.StatusOK:
		return searchResultOther
	case w.hasBody:
		return searchResultMatch
	default:
		return searchResultEmpty
	}
}

var (
	searchRoutes  = [...]searchRoute{searchRouteQuery, searchRouteEvents}
	searchResults = [...]searchResult{
		searchResultMatch, searchResultEmpty, searchResultWorkBudget, searchResultOther,
	}
	searchBucketBounds = [...]time.Duration{
		500 * time.Microsecond, time.Millisecond, 2 * time.Millisecond,
		10 * time.Millisecond, 100 * time.Millisecond, time.Second, 5 * time.Second,
	}
)

type searchHistogramSeries struct {
	buckets [len(searchBucketBounds)]uint64
	count   uint64
	sum     float64
}

type searchHistogram struct {
	mu           sync.Mutex
	series       [len(searchRoutes)][len(searchResults)]searchHistogramSeries
	requestNanos [len(requestSearchPhaseNames)]atomic.Uint64
}

var requestSearchPhaseNames = [...]string{
	"capture", "scan", "wal_uncovered", "wal_read", "wal_decode", "retained_uncovered", "retained_decode",
}

func (h *searchHistogram) recordRequestPhases(p *RequestSearchPhases) {
	for i, elapsed := range [...]time.Duration{
		p.Capture, p.Scan, p.WALUncovered, p.WALRead, p.WALDecode, p.RetainedUncovered, p.RetainedDecode,
	} {
		if elapsed != 0 {
			h.requestNanos[i].Add(uint64(elapsed))
		}
	}
}

func (h *searchHistogram) observe(route searchRoute, result searchResult, elapsed time.Duration) {
	i, j := slices.Index(searchRoutes[:], route), slices.Index(searchResults[:], result)
	if i < 0 || j < 0 {
		return
	}
	// The monotonic clock can report the same tick at both ends.
	elapsed = max(elapsed, time.Nanosecond)
	h.mu.Lock()
	defer h.mu.Unlock()
	s := &h.series[i][j]
	s.count++
	s.sum += elapsed.Seconds()
	for k, bound := range searchBucketBounds {
		if elapsed <= bound {
			s.buckets[k]++
		}
	}
}

func (h *searchHistogram) appendMetrics(body []byte) []byte {
	h.mu.Lock()
	series := h.series
	h.mu.Unlock()

	const name = "bog_search_duration_seconds"
	body = append(body, "# TYPE "+name+" histogram\n"...)
	for i, route := range searchRoutes {
		for j, result := range searchResults {
			s := series[i][j]
			for k, bound := range searchBucketBounds {
				body = fmt.Appendf(body, name+"_bucket{route=%q,result=%q,le=\"%g\"} %d\n",
					route, result, bound.Seconds(), s.buckets[k])
			}
			body = fmt.Appendf(body, name+"_bucket{route=%q,result=%q,le=\"+Inf\"} %d\n", route, result, s.count)
			body = fmt.Appendf(body, name+"_count{route=%q,result=%q} %d\n", route, result, s.count)
			body = fmt.Appendf(body, name+"_sum{route=%q,result=%q} %g\n", route, result, s.sum)
		}
	}
	const phaseName = "bog_request_search_phase_seconds"
	body = append(body, "# TYPE "+phaseName+" counter\n"...)
	for i, phase := range requestSearchPhaseNames {
		elapsed := float64(h.requestNanos[i].Load()) / float64(time.Second)
		body = fmt.Appendf(body, phaseName+"_total{phase=%q} %g\n", phase, elapsed)
	}
	return body
}
