package main

import (
	"errors"
	"fmt"
	"math"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/readiness"
)

func TestMetricsMethodsAndMeasurements(t *testing.T) {
	var search searchHistogram
	noProbe := func() (readiness.Snapshot, error) {
		t.Error("non-GET called the readiness probe")
		return readiness.Snapshot{}, nil
	}
	noRSS := func() (uint64, error) {
		t.Error("non-GET measured RSS")
		return 0, nil
	}
	h := metricsHandler(noProbe, noRSS, &search)
	for _, method := range []string{http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions, http.MethodPatch, http.MethodTrace, "UNKNOWN"} {
		out := eventRequest(t, h, method, "/metrics")
		if out.Code != http.StatusMethodNotAllowed || out.Header().Get("Allow") != http.MethodGet || out.Body.Len() != 0 {
			t.Errorf("%s /metrics = %d %v %q", method, out.Code, out.Header(), out.Body)
		}
	}

	unavailable := errors.New("measurement unavailable")
	for _, tc := range []struct {
		name     string
		snapshot readiness.Snapshot
		fsErr    error
		rss      uint64
		rssErr   error
	}{
		{name: "ready", snapshot: readiness.Snapshot{Ready: true, AvailableBytes: new(uint64(2048))}, rss: 8192},
		{name: "zero", snapshot: readiness.Snapshot{DiskFull: true, AvailableBytes: new(uint64(0))}, rss: 8192},
		{name: "unavailable", snapshot: readiness.Snapshot{DiskFull: true}, fsErr: unavailable, rssErr: unavailable},
		{name: "filesystem unavailable", fsErr: unavailable, rss: 8192},
		{name: "RSS unavailable", snapshot: readiness.Snapshot{Ready: true, AvailableBytes: new(uint64(2048))}, rssErr: unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := metricsHandler(func() (readiness.Snapshot, error) { return tc.snapshot, tc.fsErr },
				func() (uint64, error) { return tc.rss, tc.rssErr }, &search)
			out := eventRequest(t, h, http.MethodGet, "/metrics")
			media, params, err := mime.ParseMediaType(out.Header().Get("Content-Type"))
			if err != nil || media != "application/openmetrics-text" || params["version"] != "1.0.0" || params["charset"] != "utf-8" {
				t.Fatalf("Content-Type = %q (%v)", out.Header().Get("Content-Type"), err)
			}
			samples := metricsSamples(t, out)
			ready, full := 0.0, 0.0
			if tc.snapshot.Ready {
				ready = 1
			}
			if tc.snapshot.DiskFull {
				full = 1
			}
			for name, want := range map[string]float64{
				"bog_write_ready": ready, "bog_write_disk_full": full, "bog_memory_budget_bytes": 268435456,
			} {
				requireMetric(t, samples, name, want)
				if !strings.Contains(out.Body.String(), "# TYPE "+name+" gauge\n") {
					t.Errorf("missing gauge type for %s", name)
				}
			}
			if tc.snapshot.AvailableBytes != nil {
				requireMetric(t, samples, "bog_filesystem_available_bytes", float64(*tc.snapshot.AvailableBytes))
			} else if _, ok := samples["bog_filesystem_available_bytes"]; ok {
				t.Error("emitted unavailable filesystem bytes")
			}
			if tc.rssErr == nil {
				requireMetric(t, samples, "bog_process_resident_memory_bytes", float64(tc.rss))
			} else if _, ok := samples["bog_process_resident_memory_bytes"]; ok {
				t.Error("emitted unavailable resident memory")
			}
		})
	}
}

func TestMetricsDiskFullAndRecovery(t *testing.T) {
	mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
	if mount == "" {
		t.Skip("requires a dedicated tmpfs via SLIPWAY_PARAM_ENOSPC_MOUNT")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	const tmpfsMagic = 0x01021994
	if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (256<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
		t.Fatalf("want an empty dedicated tmpfs of at most 256 MiB: %+v", fs)
	}
	dir, filler := eventTestDiskPaths(t, mount)
	_, h := eventServer(t, dir, 1<<20)
	ingest := func(second int, want int, body string) {
		t.Helper()
		out := eventRequest(t, h, http.MethodPost, "/ingest", eventTestRow(second, "/target"))
		if out.Code != want || out.Body.String() != body {
			t.Fatalf("ingest = %d %q, want %d %q", out.Code, out.Body, want, body)
		}
	}
	check := func(ready, full float64, empty bool) {
		t.Helper()
		samples := metricsSamples(t, eventRequest(t, h, http.MethodGet, "/metrics"))
		requireMetric(t, samples, "bog_write_ready", ready)
		requireMetric(t, samples, "bog_write_disk_full", full)
		name := "bog_filesystem_available_bytes"
		if empty {
			requireMetric(t, samples, name, 0)
		} else if samples[name] <= 0 {
			t.Fatalf("%s = %g, want positive headroom", name, samples[name])
		}
		if samples["bog_process_resident_memory_bytes"] <= 0 {
			t.Fatal("expected a positive RSS measurement")
		}
	}
	ingest(1, http.StatusNoContent, "")
	check(1, 0, false)
	fillEventTestDisk(t, filler)
	check(0, 1, true)
	ingest(2, http.StatusServiceUnavailable, "disk full\n")
	check(0, 1, true)
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	check(0, 1, false)
	ingest(2, http.StatusNoContent, "")
	check(1, 0, false)
}

func TestMetricsSearchResults(t *testing.T) {
	const query = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:05:00Z"
	for _, tc := range []struct {
		name string
		work uint64
	}{
		{"successful searches", 1 << 20},
		{"refusals", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, h := eventServer(t, t.TempDir(), tc.work)
			seed := eventRequest(t, h, http.MethodPost, "/ingest", eventTestRow(1, "/target"))
			if seed.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d %q", seed.Code, seed.Body)
			}
			wantCounts := map[string]float64{}
			check := func(method, path string, code int, body, allow string) {
				t.Helper()
				out := eventRequest(t, h, method, path)
				if out.Code != code || out.Header().Get("Allow") != allow ||
					(body == "NDJSON" && out.Body.Len() == 0) || (body != "NDJSON" && out.Body.String() != body) {
					t.Fatalf("%s %s = %d %v %q", method, path, out.Code, out.Header(), out.Body)
				}
			}
			if tc.work == 1 {
				check(http.MethodGet, query+"&contains=/target", http.StatusServiceUnavailable, "query work budget exhausted\n", "")
				check(http.MethodGet, "/query", http.StatusBadRequest, "missing start\n", "")
				wantCounts[`route="query",result="work_budget"`] = 1
				wantCounts[`route="query",result="other"`] = 1
			} else {
				check(http.MethodGet, query+"&contains=/target", http.StatusOK, "NDJSON", "")
				check(http.MethodGet, query+"&contains=/missing", http.StatusOK, "", "")
				check(http.MethodGet, eventURL, http.StatusOK, "NDJSON", "")
				check(http.MethodGet, strings.Replace(eventURL, "/target", "/missing", 1), http.StatusOK, "", "")
				for _, route := range []string{"query", "events"} {
					for _, result := range []string{"match", "empty"} {
						wantCounts[fmt.Sprintf("route=%q,result=%q", route, result)] = 1
					}
				}
			}
			check(http.MethodPost, "/query", http.StatusMethodNotAllowed, "", "GET, DELETE")
			check(http.MethodDelete, query, http.StatusBadRequest, "invalid cursor\n", "")
			check(http.MethodHead, "/events", http.StatusMethodNotAllowed, "", "GET")
			check(http.MethodHead, "/metrics", http.StatusMethodNotAllowed, "", "GET")
			check(http.MethodPost, "/metrics", http.StatusMethodNotAllowed, "", "GET")

			out := eventRequest(t, h, http.MethodGet, "/metrics")
			samples := metricsSamples(t, out)
			const name = "bog_search_duration_seconds"
			for _, route := range []string{"query", "events"} {
				for _, result := range []string{"match", "empty", "work_budget", "other"} {
					labels := fmt.Sprintf("route=%q,result=%q", route, result)
					count := wantCounts[labels]
					requireMetric(t, samples, name+"_count{"+labels+"}", count)
					sum, ok := samples[name+"_sum{"+labels+"}"]
					if !ok || (sum > 0) != (count > 0) || math.IsInf(sum, 0) || math.IsNaN(sum) {
						t.Errorf("%s sum = %g, present=%t, count=%g", labels, sum, ok, count)
					}
					prev := 0.0
					for _, bound := range []string{"0.01", "0.1", "1", "5", "+Inf"} {
						bucket := name + "_bucket{" + labels + ",le=" + strconv.Quote(bound) + "}"
						value, ok := samples[bucket]
						if !ok || value < prev || value > count || (bound == "+Inf" && value != count) {
							t.Errorf("%s = %g, present=%t, previous=%g, count=%g", bucket, value, ok, prev, count)
						}
						prev = value
					}
				}
			}
			const histogramType = "# TYPE " + name + " histogram\n"
			_, first, ok := strings.Cut(out.Body.String(), histogramType)
			again := eventRequest(t, h, http.MethodGet, "/metrics")
			_, second, found := strings.Cut(again.Body.String(), histogramType)
			if !ok || again.Code != http.StatusOK || !found || first != second {
				t.Fatal("repeated scrape changed the histogram")
			}
		})
	}
}

func TestSearchHistogramBuckets(t *testing.T) {
	var search searchHistogram
	for _, bound := range []time.Duration{10 * time.Millisecond, 100 * time.Millisecond, time.Second, 5 * time.Second} {
		search.observe(httpapi.SearchRouteQuery, httpapi.SearchResultMatch, bound)
		search.observe(httpapi.SearchRouteQuery, httpapi.SearchResultMatch, bound+time.Nanosecond)
	}
	h := metricsHandler(func() (readiness.Snapshot, error) { return readiness.Snapshot{}, nil }, processRSS, &search)
	samples := metricsSamples(t, eventRequest(t, h, http.MethodGet, "/metrics"))
	const bucket = `bog_search_duration_seconds_bucket{route="query",result="match",le=`
	for bound, count := range map[string]float64{"0.01": 1, "0.1": 3, "1": 5, "5": 7, "+Inf": 8} {
		requireMetric(t, samples, bucket+strconv.Quote(bound)+"}", count)
	}
}

func TestSearchHistogramConcurrentScrapes(t *testing.T) {
	var search searchHistogram
	h := metricsHandler(func() (readiness.Snapshot, error) { return readiness.Snapshot{}, nil },
		func() (uint64, error) { return 8192, nil }, &search)
	const workers, iterations = 8, 1000
	var writers sync.WaitGroup
	defer writers.Wait()
	for range workers {
		writers.Go(func() {
			for range iterations {
				search.observe(httpapi.SearchRouteEvents, httpapi.SearchResultEmpty, 125*time.Millisecond)
			}
		})
	}
	check := func() float64 {
		t.Helper()
		samples := metricsSamples(t, eventRequest(t, h, http.MethodGet, "/metrics"))
		const labels = `route="events",result="empty"`
		count := samples["bog_search_duration_seconds_count{"+labels+"}"]
		requireMetric(t, samples, "bog_search_duration_seconds_sum{"+labels+"}", count/8)
		for bound, want := range map[string]float64{"0.01": 0, "0.1": 0, "1": count, "5": count, "+Inf": count} {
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
