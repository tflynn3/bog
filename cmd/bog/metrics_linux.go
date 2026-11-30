package main

import (
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"bog/internal/httpapi"
	"bog/internal/readiness"
)

var (
	searchRoutes  = [...]httpapi.SearchRoute{httpapi.SearchRouteQuery, httpapi.SearchRouteEvents}
	searchResults = [...]httpapi.SearchResult{
		httpapi.SearchResultMatch, httpapi.SearchResultEmpty, httpapi.SearchResultWorkBudget, httpapi.SearchResultOther,
	}
	searchBucketBounds = [...]time.Duration{10 * time.Millisecond, 100 * time.Millisecond, time.Second, 5 * time.Second}
)

type searchHistogramSeries struct {
	buckets [len(searchBucketBounds)]uint64
	count   uint64
	sum     float64
}

type searchHistogram struct {
	mu     sync.Mutex
	series [len(searchRoutes)][len(searchResults)]searchHistogramSeries
}

func (h *searchHistogram) observe(route httpapi.SearchRoute, result httpapi.SearchResult, elapsed time.Duration) {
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
	return body
}

func metricsHandler(snapshot func() (readiness.Snapshot, error), rss func() (uint64, error), search *searchHistogram) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		current, err := snapshot()
		body := appendGauge(nil, "bog_write_ready", metricBool(current.Ready))
		body = appendGauge(body, "bog_write_disk_full", metricBool(current.DiskFull))
		if err == nil && current.AvailableBytes != nil {
			body = appendGauge(body, "bog_filesystem_available_bytes", *current.AvailableBytes)
		}
		if residentBytes, err := rss(); err == nil {
			body = appendGauge(body, "bog_process_resident_memory_bytes", residentBytes)
		}
		body = appendGauge(body, "bog_memory_budget_bytes", residentMemoryBudget)
		body = search.appendMetrics(body)
		body = append(body, "# EOF\n"...)
		w.Header().Set("Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if n, err := w.Write(body); err != nil || n != len(body) {
			panic(http.ErrAbortHandler)
		}
	}
}

func appendGauge(body []byte, name string, value uint64) []byte {
	return fmt.Appendf(body, "# TYPE %s gauge\n%s %d\n", name, name, value)
}

func metricBool(value bool) uint64 {
	if value {
		return 1
	}
	return 0
}
