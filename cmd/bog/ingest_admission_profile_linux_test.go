//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Run with -trace to separate group fill, commit barriers and checkpoint
// work during a refill benchmark. Supply a 1,000-row-per-batch NDJSON file.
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
	f, err := os.Open(fixture)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, f.Close()) }()
	var batches [][]byte
	input := bufio.NewScanner(f)
	input.Buffer(make([]byte, 64<<10), 4<<20)
	var batch []byte
	var rows int
	for input.Scan() {
		batch = append(batch, input.Bytes()...)
		batch = append(batch, '\n')
		rows++
		if rows%1000 == 0 {
			batches = append(batches, batch)
			batch = nil
		}
	}
	requireCheckpointOK(t, input.Err())
	if rows == 0 || len(batch) != 0 {
		t.Fatal("fixture must contain whole 1,000-row batches")
	}
	var base string
	var process *child
	dir := privateDataDir(t)
	digest := sha256.New()
	for _, batch := range batches {
		digest.Write(batch)
	}
	t.Logf("fixture SHA-256 %x, writers %d, durable, fresh store", digest.Sum(nil), writers)
	if os.Getenv("BOG_BACKFILL_TRACE") == "1" {
		base = traceBackfillListener(t)
	} else {
		binary := os.Getenv("BOG_BACKFILL_BINARY")
		if binary == "" {
			binary = buildVolumeTestBinary(t)
		}
		wire, err := exec.CommandContext(t.Context(), "sha256sum", binary).Output()
		requireCheckpointOK(t, err)
		t.Logf("binary %s", strings.TrimSpace(string(wire)))
		service, child := startMetricsServer(t, binary, dir, "-ocsf=true")
		base, process = service.base, child
	}
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: writers}}
	defer client.CloseIdleConnections()
	var group, ready sync.WaitGroup
	ready.Add(writers)
	barrier := make(chan struct{})
	for writer := range writers {
		group.Go(func() {
			ready.Done()
			<-barrier
			for i := writer; i < len(batches); i += writers {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/ingest", bytes.NewReader(batches[i]))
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
				if err := errors.Join(err, response.Body.Close()); err != nil || response.StatusCode != http.StatusNoContent || len(body) != 0 {
					t.Errorf("batch %d: %s %q (%v)", i, response.Status, body, err)
					return
				}
			}
		})
	}
	ready.Wait()
	start := time.Now()
	close(barrier)
	group.Wait()
	elapsed := time.Since(start)
	if t.Failed() {
		return
	}
	t.Logf("%d rows in %s (%.0f rows/s)", rows, elapsed, float64(rows)/elapsed.Seconds())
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

func traceBackfillListener(t *testing.T) string {
	t.Helper()
	cfg, err := parseFlags([]string{"-ocsf=true"}, io.Discard)
	requireCheckpointOK(t, err)
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	probe, err := s.root.Open(".")
	requireCheckpointOK(t, err)
	h, api := newReadyHandler(t.Context(), cfg, s, probe, false)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, errors.Join(api.Close(ctx), probe.Close()))
	})
	s.startMaintenance(false)
	t.Cleanup(s.stopMaintenance)
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return server.URL
}
