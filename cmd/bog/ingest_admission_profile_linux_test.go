//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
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
	"runtime"
	"runtime/trace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/store"
)

const backfillV82Revision = "aec6c294dcf4f4ade473842e3984bd848f25a26d"
const backfillJ3MinRate = 2_200_000

type backfillResponder struct {
	role, revision, sha256 string
	modified               bool
}

type backfillProfileWorkload struct {
	FixtureSHA256 string
	Rows          int
	Writers       int
	GoProcessors  int
}

type backfillCandidateMeasurement struct {
	Workload  backfillProfileWorkload
	Responder string
	Elapsed   time.Duration
}

func (m backfillCandidateMeasurement) checkParity(workload backfillProfileWorkload, victoriaElapsed time.Duration) error {
	if m.Workload != workload {
		return fmt.Errorf("unmatched backfill workloads: Bog %+v, VictoriaLogs %+v", m.Workload, workload)
	}
	if m.Elapsed <= 0 || victoriaElapsed <= 0 {
		return fmt.Errorf("invalid receipt durations: Bog %s, VictoriaLogs %s", m.Elapsed, victoriaElapsed)
	}
	bogRate := float64(workload.Rows) / m.Elapsed.Seconds()
	if m.Elapsed > victoriaElapsed || bogRate < backfillJ3MinRate {
		return fmt.Errorf("J3 parity missed: Bog %.3f durable rows/s, VictoriaLogs %.3f buffered rows/s, floor %d rows/s",
			bogRate, float64(workload.Rows)/victoriaElapsed.Seconds(), backfillJ3MinRate)
	}
	return nil
}

func (r backfillResponder) String() string {
	return fmt.Sprintf("role=%s revision=%s modified=%t executable_sha256=%s", r.role, r.revision, r.modified, r.sha256)
}

func identifyBackfillResponder(t *testing.T, role, binary string) backfillResponder {
	t.Helper()
	r := backfillResponder{role: role, revision: "unknown", sha256: "unknown"}
	if binary == "" {
		return r
	}
	f, err := os.Open(binary)
	requireCheckpointOK(t, err)
	digest := sha256.New()
	_, err = io.Copy(digest, f)
	requireCheckpointOK(t, errors.Join(err, f.Close()))
	r.sha256 = fmt.Sprintf("%x", digest.Sum(nil))
	if info, err := buildinfo.ReadFile(binary); err == nil {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				r.revision = setting.Value
			case "vcs.modified":
				r.modified = setting.Value == "true"
			}
		}
	}
	return r
}

// Run with -trace to separate group fill, commit barriers and checkpoint
// work during a refill benchmark. Supply a 1,000-row-per-batch NDJSON file
// or select the synthetic 32-writer workload with BOG_BACKFILL_J1=1.
// Supply a clean, VCS-stamped v8.2 build via BOG_BACKFILL_V82_BINARY to
// run the comparator. BOG_BACKFILL_TRACE=1 diagnoses candidate refusals
// in a separate run. BOG_BACKFILL_VL_PID identifies the running comparator.
// For the eight-writer J3 gate, set BOG_BACKFILL_PARITY_FILE to the same fresh
// path in both arms and run Bog first. The VictoriaLogs arm checks the paired rate.
func TestStandaloneBackfillProfile(t *testing.T) {
	fixture := os.Getenv("BOG_BACKFILL_FIXTURE")
	synthetic := os.Getenv("BOG_BACKFILL_J1") == "1"
	parityFile := os.Getenv("BOG_BACKFILL_PARITY_FILE")
	if fixture == "" && !synthetic && parityFile == "" {
		t.Skip("set BOG_BACKFILL_FIXTURE or BOG_BACKFILL_J1 to profile a backfill workload")
	}
	writers := 8
	if synthetic {
		if fixture != "" {
			t.Fatal("select one backfill fixture")
		}
		writers = 32
	}
	if value := os.Getenv("BOG_BACKFILL_WRITERS"); value != "" {
		var err error
		writers, err = strconv.Atoi(value)
		requireCheckpointOK(t, err)
		if writers < 1 || writers > standaloneIngestRequests {
			t.Fatalf("invalid writer count %d", writers)
		}
	}
	if synthetic && writers != 32 {
		t.Fatal("the J1 workload requires 32 writers")
	}
	var batches [][]byte
	if synthetic {
		epoch := time.Now().UTC().Truncate(24 * time.Hour)
		var batch [1000]store.Row
		batches = make([][]byte, 32*64)
		for b := range batches {
			for k := range batch {
				batch[k], _ = fullBackfillRow(epoch, b*len(batch)+k, b%32 == 31)
			}
			batches[b] = encodeBackfillBatch(batch[:])
		}
	} else {
		batches = readBackfillBatches(t, fixture, 1000)
	}
	rows := len(batches) * 1000
	var base, dir string
	var process *child
	var recorder *trace.FlightRecorder
	var responder backfillResponder
	var vlPID int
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
	external := os.Getenv("BOG_BACKFILL_VL_URL")
	v82 := os.Getenv("BOG_BACKFILL_V82_BINARY")
	traced := os.Getenv("BOG_BACKFILL_TRACE") == "1"
	binary := os.Getenv("BOG_BACKFILL_BINARY")
	workload := backfillProfileWorkload{
		FixtureSHA256: sum,
		Rows:          rows,
		Writers:       writers,
		GoProcessors:  runtime.GOMAXPROCS(0),
	}
	if parityFile != "" && (synthetic || v82 != "" || traced || writers != 8 || rows != 1_000_000) {
		t.Fatal("the J3 parity comparison requires an untraced eight-writer, million-row fixture run")
	}
	if (v82 != "" && (!synthetic || external != "" || traced || binary != "")) ||
		(traced && (external != "" || binary != "")) || (external != "" && binary != "") {
		t.Fatal("select one responder, and use the J1 workload for the pinned v8.2 comparator")
	}
	if external != "" {
		u, err := url.Parse(external)
		requireCheckpointOK(t, err)
		if u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			t.Fatal("VictoriaLogs URL must name a local IPv4 loopback listener")
		}
		base, ingestPath, receipt = external, "/insert/jsonline?_time_field=ts&_msg_field=line", http.StatusOK
		var executable string
		if value := os.Getenv("BOG_BACKFILL_VL_PID"); value != "" {
			vlPID, err = strconv.Atoi(value)
			requireCheckpointOK(t, err)
			if vlPID < 1 {
				t.Fatal("invalid VictoriaLogs PID")
			}
			executable = fmt.Sprintf("/proc/%d/exe", vlPID)
		}
		responder = identifyBackfillResponder(t, "victorialogs", executable)
		if executable != "" && responder.revision == "unknown" {
			version, err := exec.CommandContext(t.Context(), executable, "-version").Output()
			requireCheckpointOK(t, err)
			// Published VictoriaLogs builds report an abbreviated Git ID
			// in their version string even without Go VCS metadata.
			if _, revision, ok := strings.Cut(strings.TrimSpace(string(version)), "-g"); ok {
				responder.revision = revision
			}
		}
		waitBackfillVictoriaRows(t, client, base, 0, 5*time.Second)
	} else if traced {
		executable, err := os.Executable()
		requireCheckpointOK(t, err)
		responder = identifyBackfillResponder(t, "candidate-trace", executable)
		// Go test executables omit command VCS metadata.
		if responder.revision == "unknown" {
			revision, err := exec.CommandContext(t.Context(), "git", "rev-parse", "HEAD").Output()
			requireCheckpointOK(t, err)
			status, err := exec.CommandContext(t.Context(), "git", "status", "--porcelain").Output()
			requireCheckpointOK(t, err)
			responder.revision = strings.TrimSpace(string(revision))
			responder.modified = len(status) != 0
		}
		recorder = trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 15 * time.Second, MaxBytes: 32 << 20})
		requireCheckpointOK(t, recorder.Start())
		defer recorder.Stop()
		base = traceBackfillListener(t)
	} else {
		role := "candidate"
		if v82 != "" {
			binary, role = v82, "pinned-v8.2"
		}
		if binary == "" {
			binary = buildVolumeTestBinary(t)
		}
		responder = identifyBackfillResponder(t, role, binary)
		if v82 != "" && (responder.revision != backfillV82Revision || responder.modified) {
			t.Fatalf("%s: expected clean revision %s", responder, backfillV82Revision)
		}
		dir = privateDataDir(t)
		service, child := startMetricsServer(t, binary, dir, "-ocsf=true")
		base, process = service.base, child
	}
	t.Log(responder)
	trace.Log(t.Context(), "backfill.responder", responder.String())

	type failedReceipt struct {
		contentLength int64
		status        int
		body          string
		err           error
	}
	var group, ready sync.WaitGroup
	receipts := make([]time.Time, len(batches))
	failures := make([]failedReceipt, len(batches))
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
					failures[i] = failedReceipt{contentLength: int64(len(batches[i])), err: err}
					return
				}
				if traced {
					req.Header.Set("Bog-Backfill-Batch", strconv.Itoa(i))
				}
				response, err := client.Do(req)
				if err != nil {
					failures[i] = failedReceipt{contentLength: req.ContentLength, err: err}
					return
				}
				body, err := io.ReadAll(response.Body)
				if err := errors.Join(err, response.Body.Close()); err != nil || response.StatusCode != receipt || receipt == http.StatusNoContent && len(body) != 0 {
					failures[i] = failedReceipt{req.ContentLength, response.StatusCode, string(body), err}
					if v82 != "" {
						// Keep the frozen assignment and send each batch once.
						continue
					}
					return
				}
				receipts[i] = time.Now()
			}
		})
	}
	ready.Wait()
	start := time.Now()
	close(barrier)
	group.Wait()
	acknowledged := 0
	for _, receipt := range receipts {
		if !receipt.IsZero() {
			acknowledged++
		}
	}
	if acknowledged != len(receipts) {
		var stages map[int]string
		if recorder != nil {
			stages = traceBackfillRefusals(t, recorder)
		}
		// At the pinned revision, sixteen slots each charge at most 256 KiB
		// for these standalone bodies. That cannot exhaust its 12 MiB pool.
		v82SlotsOnly := v82 != "" && !slices.ContainsFunc(batches, func(b []byte) bool { return len(b)+1 > 256<<10 })
		slotRefusals := 0
		for batch, failure := range failures {
			if failure.err == nil && failure.status == 0 {
				continue
			}
			stage := stages[batch]
			if stage == "" {
				stage = backfillFailureStage(failure.status, failure.body)
			}
			if v82SlotsOnly && failure.status == http.StatusServiceUnavailable && failure.body == "busy\n" {
				stage = "handler slots full"
				slotRefusals++
			}
			t.Logf("%s batch=%d content_length=%d status=%d refusal_stage=%q body=%q error=%v",
				responder, batch, failure.contentLength, failure.status, stage, failure.body, failure.err)
		}
		if slotRefusals != 0 {
			t.Log("J1 oracle blocked: the pinned v8.2 comparator refused requests; complete throughput and disk denominators are unavailable")
		}
		t.Fatalf("%s: %d/%d complete receipts", responder, acknowledged, len(receipts))
	}
	last := slices.MaxFunc(receipts, time.Time.Compare)
	elapsed := last.Sub(start)
	t.Logf("%s: %d/%d receipts, %d rows in %s (%.0f rows/s)", responder, acknowledged, len(receipts), rows, elapsed, float64(rows)/elapsed.Seconds())
	intakeLimit := 8 * time.Second
	if synthetic {
		intakeLimit = 12 * time.Second
	}
	if elapsed > intakeLimit {
		t.Fatalf("intake took %s", elapsed)
	}
	deadline := last.Add(12 * time.Second)
	if receipt == http.StatusOK {
		waitBackfillVictoriaRows(t, client, base, rows, time.Until(deadline))
		t.Logf("VictoriaLogs counted %d rows by %s after the final receipt", rows, time.Since(last))
		if vlPID != 0 {
			status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", vlPID))
			requireCheckpointOK(t, err)
			for line := range strings.SplitSeq(string(status), "\n") {
				if strings.HasPrefix(line, "VmHWM:") {
					t.Logf("VictoriaLogs %s", line)
					break
				}
			}
		}
		if dir := os.Getenv("BOG_BACKFILL_VL_DATA_DIR"); dir != "" {
			logBackfillDiskAt(t, dir, deadline)
		}
		if parityFile != "" {
			data, err := os.ReadFile(parityFile)
			requireCheckpointOK(t, err)
			var candidate backfillCandidateMeasurement
			requireCheckpointOK(t, json.Unmarshal(data, &candidate))
			t.Logf("J3 comparison: %s against %s, fixture=%s writers=%d gomaxprocs=%d, final receipts Bog=%s VictoriaLogs=%s",
				candidate.Responder, responder, sum, writers, workload.GoProcessors, candidate.Elapsed, elapsed)
			requireCheckpointOK(t, candidate.checkParity(workload, elapsed))
		}
		return
	}
	checkpointCtx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	for {
		req, err := http.NewRequestWithContext(checkpointCtx, http.MethodGet, base+"/checkpointz", nil)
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
			t.Logf("checkpoint selected ordinal %d after %s, stored bytes %d", status.Rows, time.Since(last), status.StoredBytes)
			if process != nil {
				checkCheckpointProcessMemory(t, process)
				logBackfillDiskAt(t, dir, deadline)
			}
			if parityFile != "" {
				file, err := os.OpenFile(parityFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
				requireCheckpointOK(t, err)
				measurement := backfillCandidateMeasurement{Workload: workload, Responder: responder.String(), Elapsed: elapsed}
				err = json.NewEncoder(file).Encode(measurement)
				requireCheckpointOK(t, errors.Join(err, file.Close()))
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint covers %d/%d rows", status.Rows, rows)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestBackfillProfileParity(t *testing.T) {
	workload := backfillProfileWorkload{FixtureSHA256: "fixture", Rows: 1_000_000, Writers: 8, GoProcessors: 4}
	tests := []struct {
		name    string
		bog, vl time.Duration
		fixture string
		wantErr string
	}{
		{name: "matched rate", bog: 400 * time.Millisecond, vl: 400 * time.Millisecond, fixture: "fixture"},
		{name: "slower than comparator", bog: 400*time.Millisecond + time.Nanosecond, vl: 400 * time.Millisecond, fixture: "fixture", wantErr: "J3 parity missed"},
		{name: "below floor", bog: 460 * time.Millisecond, vl: 500 * time.Millisecond, fixture: "fixture", wantErr: "J3 parity missed"},
		{name: "different fixture", bog: 400 * time.Millisecond, vl: 400 * time.Millisecond, fixture: "other", wantErr: "unmatched backfill workloads"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := backfillCandidateMeasurement{Workload: workload, Elapsed: test.bog}
			comparator := workload
			comparator.FixtureSHA256 = test.fixture
			err := candidate.checkParity(comparator, test.vl)
			if test.wantErr == "" {
				requireCheckpointOK(t, err)
			} else if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("parity error = %v, want %q", err, test.wantErr)
			}
		})
	}
}

func logBackfillDiskAt(t *testing.T, dir string, deadline time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-timer.C:
		logBackfillDisk(t, t.Context(), dir)
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
}

func backfillFailureStage(status int, body string) string {
	switch {
	case status == 0:
		return "request transport"
	case status == http.StatusServiceUnavailable && body == "busy\n":
		return "admission (trace required)"
	case status == http.StatusServiceUnavailable && body == "WAL unavailable\n":
		return "WAL append (trace required)"
	case status == http.StatusServiceUnavailable && body == "disk full\n":
		return "disk full"
	case status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge:
		return "request validation"
	default:
		return "unexpected receipt"
	}
}

// Join the profile task to the nested ingest task so connection reuse and
// identical Content-Length values cannot misattribute a refusal.
func traceBackfillRefusals(t *testing.T, recorder *trace.FlightRecorder) map[int]string {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "refusals.trace"))
	requireCheckpointOK(t, err)
	_, err = recorder.WriteTo(file)
	requireCheckpointOK(t, errors.Join(err, file.Close()))
	recorder.Stop()
	cmd := exec.CommandContext(t.Context(), "go", "tool", "trace", "-d=parsed", file.Name())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, cmd.Start())
	input := bufio.NewScanner(out)
	parents := make(map[uint64]uint64)
	batches := make(map[uint64]int)
	stages := make(map[int]string)
	for input.Scan() {
		line := input.Text()
		var id, parent uint64
		var kind, category, message string
		_, task, taskBegin := strings.Cut(line, " TaskBegin ")
		if _, fields, ok := strings.Cut(task, " ID="); taskBegin && ok {
			if n, _ := fmt.Sscanf(fields, "%d Parent=%d Type=%q", &id, &parent, &kind); n == 3 && kind == "ingest" {
				parents[id] = parent
			}
		}
		_, log, ok := strings.Cut(line, " Task=")
		if !ok || (!strings.Contains(log, `Category="backfill.batch"`) && !strings.Contains(log, `Category="ingest.refused"`)) {
			continue
		}
		if n, _ := fmt.Sscanf(log, "%d Category=%q Message=%q", &id, &category, &message); n != 3 {
			continue
		}
		switch category {
		case "backfill.batch":
			batch, err := strconv.Atoi(message)
			if err == nil {
				batches[id] = batch
			}
		case "ingest.refused":
			if batch, ok := batches[parents[id]]; ok {
				stages[batch] = message
			}
		}
	}
	if err := input.Err(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("read refusal trace: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("parse refusal trace: %v\n%s", err, &stderr)
	}
	return stages
}

func TestBackfillProfileRefusalAttribution(t *testing.T) {
	recorder := trace.NewFlightRecorder(trace.FlightRecorderConfig{})
	requireCheckpointOK(t, recorder.Start())
	defer recorder.Stop()
	stages := []string{"handler slots full", "byte reservation refused", "WAL tail capacity"}
	for batch, stage := range stages {
		ctx, profile := trace.NewTask(t.Context(), "backfill.profile")
		trace.Log(ctx, "backfill.batch", strconv.Itoa(batch))
		ctx, ingest := trace.NewTask(ctx, "ingest")
		trace.Log(ctx, "ingest.refused", stage)
		ingest.End()
		profile.End()
	}
	got := traceBackfillRefusals(t, recorder)
	for batch, want := range stages {
		if got[batch] != want {
			t.Errorf("batch %d refusal stage = %q, want %q", batch, got[batch], want)
		}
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
	cfg, err := parseFlags([]string{"-ocsf=true", "-data-dir", privateDataDir(t)}, io.Discard)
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
	patterns := startPatterns(serveCtx, storage.source, nil)
	h, api := newStorageHandlerForSource(serveCtx, cfg, storage, patterns, probe, false, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, errors.Join(patterns.learner.Wait(ctx), api.Close(ctx), probe.Close()))
	})
	s.startMaintenance(false)
	t.Cleanup(s.stopMaintenance)
	tracedHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if batch := r.Header.Get("Bog-Backfill-Batch"); batch != "" && trace.IsEnabled() {
			ctx, task := trace.NewTask(r.Context(), "backfill.profile")
			defer task.End()
			trace.Log(ctx, "backfill.batch", batch)
			r = r.WithContext(ctx)
		}
		h.ServeHTTP(w, r)
	})
	server := httptest.NewUnstartedServer(tracedHandler)
	server.Config = newHTTPServer(tracedHandler)
	server.Start()
	t.Cleanup(func() {
		stop()
		server.Close()
	})
	return server.URL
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
