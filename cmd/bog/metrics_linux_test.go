package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

const metricsQueryBounds = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:05:00Z"

func TestMetricsOnDefaultServer(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	binary := filepath.Join(t.TempDir(), "bog")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	t.Run("search results", func(t *testing.T) { testMetricsSearchResults(t, binary) })
	t.Run("disk full and recovery", func(t *testing.T) { testMetricsDiskFullAndRecovery(t, binary) })
}

func startMetricsServer(t *testing.T, binary, dir string, flags ...string) (serviceClient, *child) {
	t.Helper()
	addr, client := startupTestAddress(t)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "", flags...)
	t.Cleanup(func() {
		if !p.reaped {
			if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
				t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
			}
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, ctx, client, p, addr.Port)
	return client, p
}

func testMetricsDiskFullAndRecovery(t *testing.T, binary string) {
	mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
	if mount == "" {
		t.Skip("requires a dedicated tmpfs via SLIPWAY_PARAM_ENOSPC_MOUNT")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	const tmpfsMagic = 0x01021994
	if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (128<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
		t.Fatalf("want an empty dedicated tmpfs of at most 128 MiB: %+v", fs)
	}
	dir, filler := eventTestDiskPaths(t, mount)
	client, p := startMetricsServer(t, binary, dir)
	client.waitReady(t, p)
	ingest := func(row store.Row, want int, body string) {
		t.Helper()
		got := client.expect(t, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, []store.Row{row})), want)
		if string(got) != body {
			t.Fatalf("ingest body = %q, want %q", got, body)
		}
	}
	check := func(ready, full float64, empty bool) {
		t.Helper()
		_, samples := scrapeMetrics(t, client)
		requireMetric(t, samples, "bog_write_ready", ready)
		requireMetric(t, samples, "bog_write_disk_full", full)
		name := "bog_filesystem_available_bytes"
		if empty {
			requireMetric(t, samples, name, 0)
		} else if samples[name] <= 0 {
			t.Fatalf("%s = %g, want positive headroom", name, samples[name])
		}
		requireMetric(t, samples, "bog_memory_budget_bytes", 268435456)
		rss := samples["bog_process_resident_memory_bytes"]
		if rss <= 0 || rss > 268435456 {
			t.Fatalf("resident memory = %g, want a positive value within the budget", rss)
		}
	}
	check(1, 0, false)
	first := store.Row{TS: eventEpoch.Add(time.Second), Line: "api[41] order=7 saved"}
	second := store.Row{TS: eventEpoch.Add(2 * time.Second), Line: "api[41] order=8 saved"}
	ingest(first, http.StatusNoContent, "")
	fillEventTestDisk(t, filler)
	check(0, 1, true)
	ingest(second, http.StatusServiceUnavailable, "disk full\n")
	check(0, 1, true)
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	check(0, 1, false)
	ingest(second, http.StatusNoContent, "")
	check(1, 0, false)
	rows := client.expect(t, http.MethodGet, metricsQueryBounds, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(rows), []store.Row{first, second})
}

func testMetricsSearchResults(t *testing.T, binary string) {
	for _, tc := range []struct {
		name string
		work uint64
	}{
		{"successful searches", 1 << 20},
		{"refusals", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := startMetricsServer(t, binary, t.TempDir(), fmt.Sprintf("-query-work-budget=%d", tc.work))
			row := eventTestRow(1, "/target")
			client.expect(t, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, []store.Row{row})), http.StatusNoContent)
			wantCounts := map[string]float64{}
			check := func(method, path string, code int, body, allow string) {
				t.Helper()
				header, got := client.expectResponse(t, method, path, "", code)
				if header.Get("Allow") != allow || string(got) != body {
					t.Fatalf("%s %s = %v %q, want Allow %q and body %q", method, path, header, got, allow, body)
				}
			}
			if tc.work == 1 {
				check(http.MethodGet, metricsQueryBounds+"&contains=/target", http.StatusServiceUnavailable, "query work budget exhausted\n", "")
				check(http.MethodGet, "/query", http.StatusBadRequest, "missing start\n", "")
				wantCounts[`route="query",result="work_budget"`] = 1
				wantCounts[`route="query",result="other"`] = 1
			} else {
				raw := client.expect(t, http.MethodGet, metricsQueryBounds+"&contains=/target", "", http.StatusOK)
				requireRawEventRows(t, bytes.NewReader(raw), []store.Row{row})
				check(http.MethodGet, metricsQueryBounds+"&contains=/missing", http.StatusOK, "", "")
				body := client.expect(t, http.MethodGet, eventURL, "", http.StatusOK)
				var event struct {
					TS    time.Time
					Line  string
					Event struct {
						ClassUID int `json:"class_uid"`
					}
				}
				if err := json.Unmarshal(body, &event); err != nil || event.Event.ClassUID != 4002 || !event.TS.Equal(row.TS) || event.Line != row.Line {
					t.Fatalf("events = %s (%v), want HTTP activity for %+v", body, err, row)
				}
				check(http.MethodGet, strings.Replace(eventURL, "/target", "/missing", 1), http.StatusOK, "", "")
				for _, route := range []string{"query", "events"} {
					for _, result := range []string{"match", "empty"} {
						wantCounts[fmt.Sprintf("route=%q,result=%q", route, result)] = 1
					}
				}
			}
			check(http.MethodPost, "/query", http.StatusMethodNotAllowed, "", "GET, DELETE")
			check(http.MethodDelete, metricsQueryBounds, http.StatusBadRequest, "invalid cursor\n", "")
			check(http.MethodHead, "/events", http.StatusMethodNotAllowed, "", "GET")
			check(http.MethodHead, "/metrics", http.StatusMethodNotAllowed, "", "GET")
			check(http.MethodPost, "/metrics", http.StatusMethodNotAllowed, "", "GET")
			check(http.MethodGet, "/metrics/", http.StatusNotFound, "404 page not found\n", "")

			first, samples := scrapeMetrics(t, client)
			const name = "bog_search_duration_seconds"
			for sample, value := range samples {
				if labels, ok := strings.CutPrefix(sample, name+"_count{"); ok {
					requireMetric(t, samples, sample, wantCounts[strings.TrimSuffix(labels, "}")])
				} else if math.IsNaN(value) || math.IsInf(value, 0) {
					t.Errorf("non-finite sample %s = %g", sample, value)
				}
			}
			for labels, count := range wantCounts {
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
			const histogramType = "# TYPE " + name + " histogram\n"
			_, firstHistogram, ok := strings.Cut(first, histogramType)
			second, _ := scrapeMetrics(t, client)
			_, secondHistogram, found := strings.Cut(second, histogramType)
			if !ok || !found || firstHistogram != secondHistogram {
				t.Fatal("repeated scrape changed the histogram")
			}
		})
	}
}

func scrapeMetrics(t *testing.T, client serviceClient) (string, map[string]float64) {
	t.Helper()
	header, data := client.expectResponse(t, http.MethodGet, "/metrics", "", http.StatusOK)
	body := string(data)
	if header.Get("Content-Type") != "application/openmetrics-text; version=1.0.0; charset=utf-8" || !strings.HasSuffix(body, "# EOF\n") {
		t.Fatalf("GET /metrics = %v %q", header, body)
	}
	samples := make(map[string]float64)
	for line := range strings.SplitSeq(body, "\n") {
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
	return body, samples
}

func requireMetric(t *testing.T, samples map[string]float64, name string, want float64) {
	t.Helper()
	if got, ok := samples[name]; !ok || got != want {
		t.Errorf("%s = %g, present=%t, want %g", name, got, ok, want)
	}
}
