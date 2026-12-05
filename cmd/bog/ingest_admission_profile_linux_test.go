//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/trace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Run with -trace and BOG_BACKFILL_TRACE=1 to correlate intake with commit
// and checkpoint work. Set BOG_BACKFILL_ARCHIVE=1 for archive-enabled serving.
// Supply a 1,000-row-per-batch NDJSON file.
func TestStandaloneBackfillProfile(t *testing.T) {
	fixture := os.Getenv("BOG_BACKFILL_FIXTURE")
	if fixture == "" {
		t.Skip("set BOG_BACKFILL_FIXTURE to profile a prebuilt NDJSON corpus")
	}
	writers := 8
	if value := os.Getenv("BOG_BACKFILL_WRITERS"); value != "" {
		var err error
		writers, err = strconv.Atoi(value)
		requireCheckpointOK(t, err)
		if writers < 1 || writers > standaloneIngestRequests {
			t.Fatalf("invalid writer count %d", writers)
		}
	}
	batches := readBackfillBatches(t, fixture, 1000)
	rows := len(batches) * 1000
	var base string
	var process *child
	ingestPath, receipt := "/ingest", http.StatusNoContent
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: writers}}
	defer client.CloseIdleConnections()
	digest := sha256.New()
	for _, batch := range batches {
		digest.Write(batch)
	}
	sum := fmt.Sprintf("%x", digest.Sum(nil))
	t.Logf("fixture SHA-256 %s, writers %d", sum, writers)
	trace.Log(t.Context(), "backfill.fixture", sum)
	if external := os.Getenv("BOG_BACKFILL_VL_URL"); external != "" {
		u, err := url.Parse(external)
		requireCheckpointOK(t, err)
		if u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			t.Fatal("VictoriaLogs URL must name a local IPv4 loopback listener")
		}
		base, ingestPath, receipt = external, "/insert/jsonline?_time_field=ts&_msg_field=line", http.StatusOK
		waitBackfillVictoriaRows(t, client, base, 0, 5*time.Second)
	} else if os.Getenv("BOG_BACKFILL_TRACE") == "1" {
		base = traceBackfillListener(t)
	} else {
		binary := os.Getenv("BOG_BACKFILL_BINARY")
		if binary == "" {
			binary = buildVolumeTestBinary(t)
		}
		wire, err := exec.CommandContext(t.Context(), "sha256sum", binary).Output()
		requireCheckpointOK(t, err)
		t.Logf("binary %s", strings.TrimSpace(string(wire)))
		flags := append([]string{"-ocsf=true"}, backfillArchiveFlags(t)...)
		service, child := startMetricsServer(t, binary, privateDataDir(t), flags...)
		base, process = service.base, child
	}
	var group, ready sync.WaitGroup
	receipts := make([]time.Time, len(batches))
	ready.Add(writers)
	barrier := make(chan struct{})
	for writer := range writers {
		group.Go(func() {
			ready.Done()
			<-barrier
			for i := writer; i < len(batches); i += writers {
				ctx := traceBackfillUpload(t.Context(), i, len(batches[i]))
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+ingestPath, bytes.NewReader(batches[i]))
				if err != nil {
					t.Errorf("batch %d: %v", i, err)
					return
				}
				response, err := client.Do(req)
				if err != nil {
					t.Errorf("batch %d: %v", i, err)
					return
				}
				body, err := io.ReadAll(response.Body)
				if err := errors.Join(err, response.Body.Close()); err != nil || response.StatusCode != receipt || receipt == http.StatusNoContent && len(body) != 0 {
					t.Errorf("batch %d: %s %q (%v)", i, response.Status, body, err)
					return
				}
				receipts[i] = time.Now()
				if trace.IsEnabled() {
					trace.Logf(ctx, "backfill.client-ack", "batch=%d", i)
				}
			}
		})
	}
	ready.Wait()
	start := time.Now()
	close(barrier)
	group.Wait()
	if t.Failed() {
		return
	}
	last := slices.MaxFunc(receipts, time.Time.Compare)
	elapsed := last.Sub(start)
	t.Logf("%d rows in %s (%.0f rows/s)", rows, elapsed, float64(rows)/elapsed.Seconds())
	if receipt == http.StatusOK {
		if elapsed > 12*time.Second {
			t.Fatalf("VictoriaLogs intake took %s", elapsed)
		}
		deadline := last.Add(12 * time.Second)
		waitBackfillVictoriaRows(t, client, base, rows, time.Until(deadline))
		t.Logf("VictoriaLogs counted %d rows by %s after the final receipt", rows, time.Since(last))
		if dir := os.Getenv("BOG_BACKFILL_VL_DATA_DIR"); dir != "" {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			select {
			case <-timer.C:
				logBackfillDisk(t, t.Context(), dir)
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
		}
		return
	}
	deadline := time.Now().Add(12 * time.Second)
	for {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/checkpointz", nil)
		requireCheckpointOK(t, err)
		response, err := client.Do(req)
		requireCheckpointOK(t, err)
		body, err := io.ReadAll(response.Body)
		requireCheckpointOK(t, errors.Join(err, response.Body.Close()))
		if response.StatusCode != http.StatusOK {
			t.Fatal(fmt.Errorf("checkpoint: %s %q", response.Status, body))
		}
		status := decodeCheckpointStatus(t, response.Header, body)
		if status.Rows == uint64(rows) {
			t.Logf("checkpoint selected ordinal %d after %s, stored bytes %d", status.Rows, time.Since(start)-elapsed, status.StoredBytes)
			if process != nil {
				checkCheckpointProcessMemory(t, process)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint covers %d/%d rows", status.Rows, rows)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func traceBackfillUpload(ctx context.Context, batch, size int) context.Context {
	if !trace.IsEnabled() {
		return ctx
	}
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(conn httptrace.GotConnInfo) {
			trace.Logf(ctx, "backfill.client-ingest", "peer=%s batch=%d bytes=%d", conn.Conn.LocalAddr(), batch, size)
		},
	})
}

func waitBackfillVictoriaRows(t *testing.T, client *http.Client, base string, want int, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	retry := time.NewTicker(20 * time.Millisecond)
	defer retry.Stop()
	path := base + "/select/logsql/query?query=" + url.QueryEscape("* | stats count() as rows")
	var previous error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		requireCheckpointOK(t, err)
		res, err := client.Do(req)
		if err == nil {
			var row struct {
				Rows json.Number `json:"rows"`
			}
			body, readErr := io.ReadAll(res.Body)
			err = errors.Join(readErr, res.Body.Close())
			if err == nil && res.StatusCode == http.StatusOK {
				err = json.Unmarshal(body, &row)
			}
			if res.StatusCode == http.StatusOK && err == nil && string(row.Rows) == strconv.Itoa(want) {
				return
			}
			err = errors.Join(fmt.Errorf("%s, rows=%q", res.Status, row.Rows), err)
		}
		previous = err
		select {
		case <-ctx.Done():
			t.Fatalf("VictoriaLogs did not reach %d rows: %v", want, previous)
		case <-retry.C:
		}
	}
}

func readBackfillBatches(t *testing.T, path string, batchRows int) [][]byte {
	t.Helper()
	f, err := os.Open(path)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, f.Close()) }()
	input := bufio.NewScanner(f)
	input.Buffer(make([]byte, 64<<10), 4<<20)
	var batches [][]byte
	var batch []byte
	var rows int
	for input.Scan() {
		batch = append(batch, input.Bytes()...)
		batch = append(batch, '\n')
		rows++
		if rows%batchRows == 0 {
			batches = append(batches, batch)
			batch = nil
		}
	}
	requireCheckpointOK(t, input.Err())
	if len(batches) == 0 || len(batch) != 0 {
		t.Fatalf("fixture must contain whole %d-row batches", batchRows)
	}
	return batches
}

func traceBackfillListener(t *testing.T) string {
	t.Helper()
	dir := privateDataDir(t)
	flags := append([]string{"-ocsf=true"}, backfillArchiveFlags(t)...)
	// The visibility probe routes through this helper when TRACE is set.
	// A pinned binary exercises the same workload through the shipped listener.
	if binary := os.Getenv("BOG_BACKFILL_BINARY"); binary != "" && os.Getenv("BOG_BACKFILL_ARCHIVE") == "1" {
		digest, err := exec.CommandContext(t.Context(), "sha256sum", binary).Output()
		requireCheckpointOK(t, err)
		t.Logf("binary %s", strings.TrimSpace(string(digest)))
		service, child := startMetricsServer(t, binary, dir, flags...)
		t.Cleanup(func() {
			if !t.Failed() {
				checkCheckpointProcessMemory(t, child)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				logBackfillDisk(t, ctx, dir)
			}
		})
		return service.base
	}
	executable, err := os.Executable()
	requireCheckpointOK(t, err)
	digest, err := exec.CommandContext(t.Context(), "sha256sum", executable).Output()
	requireCheckpointOK(t, err)
	fields := strings.Fields(string(digest))
	if len(fields) < 2 {
		t.Fatalf("invalid executable digest %q", digest)
	}
	t.Logf("trace responder SHA-256 %s", fields[0])
	trace.Log(t.Context(), "backfill.responder", fields[0])
	cfg, err := parseFlags(append(flags, "-data-dir", dir), io.Discard)
	requireCheckpointOK(t, err)
	storage, err := openServingStorage(t.Context(), cfg, nil)
	requireCheckpointOK(t, err)
	s := storage.active
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	probe, err := s.root.Open(".")
	requireCheckpointOK(t, err)
	serveCtx, stop := context.WithCancel(t.Context())
	var source servingSearchSource
	var waitPatterns func(context.Context) error
	if s.policy.archive != nil {
		patterns := newArchivePatternRuntime(serveCtx, storage.source)
		source, waitPatterns = patterns, patterns.learner.Wait
	} else {
		patterns := startPatterns(serveCtx, storage.source, nil)
		source, waitPatterns = patterns, patterns.learner.Wait
	}
	h, api := newStorageHandlerForSource(serveCtx, cfg, storage, source, probe, false, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, errors.Join(waitPatterns(ctx), api.Close(ctx), probe.Close()))
	})
	s.startMaintenance(false)
	t.Cleanup(s.stopMaintenance)
	server := httptest.NewUnstartedServer(h)
	server.Config = newHTTPServer(h)
	server.Start()
	t.Cleanup(func() {
		stop()
		server.Close()
	})
	return server.URL
}

func backfillArchiveFlags(t *testing.T) []string {
	t.Helper()
	if os.Getenv("BOG_BACKFILL_ARCHIVE") != "1" {
		return nil
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	// The bulk intake fixture starts with empty history. It should never
	// contact the object store as part of admitting or publishing a batch.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected archive access during bulk intake: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	return []string{"-archive-url", server.URL + "/logs/load"}
}

// Record the responder's cgroup and any throttling ancestors. Read before
// and after the workload so the reported counters have a known interval.
func logBackfillCPU(t *testing.T, ctx context.Context, pid int, phase string) {
	t.Helper()
	report := func(message string) {
		t.Logf("CPU throttling %s %s", phase, message)
		trace.Logf(ctx, "backfill.cpu", "phase=%s %s", phase, message)
	}
	membership, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		report(fmt.Sprintf("unavailable: %v", err))
		return
	}
	root, group := "/sys/fs/cgroup", ""
	for line := range strings.SplitSeq(string(membership), "\n") {
		_, controllers, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		controller, path, ok := strings.Cut(controllers, ":")
		if !ok || !filepath.IsAbs(path) {
			continue
		}
		if controller == "" {
			group = filepath.Join(root, path)
		} else if slices.Contains(strings.Split(controller, ","), "cpu") {
			root = filepath.Join(root, "cpu")
			group = filepath.Join(root, path)
			break
		}
	}
	found := false
	for dir := group; dir != "" && (dir == root || strings.HasPrefix(dir, root+"/")); dir = filepath.Dir(dir) {
		data, err := os.ReadFile(filepath.Join(dir, "cpu.stat"))
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				report(fmt.Sprintf("unavailable: %v", err))
			}
			continue
		}
		fields := strings.Fields(string(data))
		var counters []string
		for i := 0; i+1 < len(fields); i += 2 {
			switch fields[i] {
			case "nr_periods", "nr_throttled", "throttled_usec", "throttled_time":
				counters = append(counters, fields[i]+"="+fields[i+1])
			}
		}
		if len(counters) != 0 {
			found = true
			report(fmt.Sprintf("cgroup=%s %s", dir, strings.Join(counters, " ")))
		}
	}
	if !found {
		report("unavailable: no cgroup CPU throttling counters")
	}
}
