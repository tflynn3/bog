package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestCheckpointCompressionJourney(t *testing.T) {
	const (
		batches   = 6
		batchRows = 6144
		totalRows = batches * batchRows
		maxAlloc  = 12_582_912
	)
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	requireCheckpointOK(t, err)
	addr := probe.Addr().(*net.TCPAddr)
	requireCheckpointOK(t, probe.Close())
	dir := privateDataDir(t)
	client := newServiceClient(addr.String())
	client.http.Transport = &http.Transport{}
	client.http.Timeout = 3 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func() *child {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		p := startChild(t, binary, dir, addr.String(), "")
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		client.http.CloseIdleConnections()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("shutdown: %v\n%s", err, p.logs.String())
		}
	}
	request := func(ctx context.Context, method, path, payload string, want int) (http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, client.base+path, strings.NewReader(payload))
		requireCheckpointOK(t, err)
		resp, err := client.http.Do(req)
		requireCheckpointOK(t, err)
		body := serviceResponse(t, resp)
		if resp.StatusCode != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, resp.StatusCode, body, want)
		}
		return resp.Header, body
	}
	status := func(ctx context.Context) checkpointStatus {
		t.Helper()
		header, body := request(ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, header, body)
	}
	checkAllocation := func(ctx context.Context) int64 {
		t.Helper()
		out, err := exec.CommandContext(ctx, "du", "-s", "-B1", dir).Output()
		requireCheckpointOK(t, err)
		fields := strings.Fields(string(out))
		if len(fields) != 2 {
			t.Fatalf("unexpected du output: %q", out)
		}
		allocated, err := strconv.ParseInt(fields[0], 10, 64)
		requireCheckpointOK(t, err)
		if allocated <= 0 {
			t.Fatalf("unexpected allocated bytes: %d", allocated)
		}
		return allocated
	}
	waitForCompression := func(ctx context.Context) checkpointStatus {
		t.Helper()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		var got checkpointStatus
		var allocated int64
		var pageRatio, pageAllocated string
		for ctx.Err() == nil {
			got = status(ctx)
			if got.Rows == totalRows && got.OrdinaryWALRetired && got.StoredBytes > 0 &&
				float64(got.DecodedBytes)/float64(got.StoredBytes) >= 1.50 {
				_, page := request(ctx, http.MethodGet, "/", "", http.StatusOK)
				pageRatio = browserStatusField(t, page, "checkpoint-compression-ratio")
				pageAllocated = browserStatusField(t, page, "data-directory-allocated-bytes")
				allocated = checkAllocation(ctx)
				if pageRatio == fmt.Sprintf("%.2f", float64(got.DecodedBytes)/float64(got.StoredBytes)) &&
					pageAllocated == strconv.FormatInt(allocated, 10) && allocated <= maxAlloc {
					t.Logf("checkpoint decoded=%d stored=%d, directory allocated=%d", got.DecodedBytes, got.StoredBytes, allocated)
					return got
				}
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
			}
		}
		t.Fatalf("compression or reclamation timed out: status=%+v du=%d page ratio=%q page allocated=%q", got, allocated, pageRatio, pageAllocated)
		return checkpointStatus{}
	}

	p := start()
	if got := status(t.Context()); got != (checkpointStatus{}) {
		t.Fatalf("bootstrap checkpoint status: %+v", got)
	}
	ingestCtx, cancelIngest := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancelIngest()
	for batch := range batches {
		payload := make([]byte, 0, batchRows*512)
		for i := batch * batchRows; i < (batch+1)*batchRows; i++ {
			row := checkpointJourneyRow(i)
			// The fixture is ASCII and uses no characters that require JSON escaping.
			payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":\"%s\"}\n", row.TS.Format(checkpointJourneyMillis), row.Line)
		}
		if len(payload) != batchRows*512 {
			t.Fatalf("bad fixture size: batch %d has %d bytes", batch, len(payload))
		}
		request(ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
	}
	cancelIngest()
	publishCtx, cancelPublish := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancelPublish()
	before := waitForCompression(publishCtx)
	cancelPublish()
	checkCheckpointProcessMemory(t, p)
	stop(p)

	p = start()
	restartCtx, cancelRestart := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancelRestart()
	if after := waitForCompression(restartCtx); after != before {
		t.Fatalf("checkpoint status changed across restart: before=%+v, after=%+v", before, after)
	}
	params := url.Values{
		"start": {"2026-01-02T00:00:00.000Z"},
		"end":   {"2026-01-02T00:00:37Z"},
		"limit": {"1000"},
		"page":  {"1"},
	}
	i := 0
	for {
		header, body := request(restartCtx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		if len(body) == 0 {
			t.Fatalf("empty query page after %d rows", i)
		}
		rows, err := store.Decode(body)
		requireCheckpointOK(t, err)
		for _, got := range rows {
			if i >= totalRows {
				t.Fatalf("unexpected extra row after %d rows", i)
			}
			want := checkpointJourneyRow(i)
			if !got.TS.Equal(want.TS) || got.Line != want.Line {
				t.Fatalf("row %d = %+v, want %+v", i, got, want)
			}
			i++
		}
		next := header.Get("Bog-Next-Cursor")
		if next == "" {
			break
		}
		params.Del("page")
		params.Set("cursor", next)
	}
	if i != totalRows {
		t.Fatalf("query returned %d rows, want %d", i, totalRows)
	}
	checkCheckpointProcessMemory(t, p)
	stop(p)
}

const checkpointJourneyMillis = "2006-01-02T15:04:05.000Z"

// checkpointJourneyRow implements the published bog/1.0/O1/J2 fixture.
func checkpointJourneyRow(i int) store.Row {
	t := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Millisecond)
	p, a := 1+i%254, i%4
	var buf [540]byte
	line := append(t.AppendFormat(buf[:0], checkpointJourneyMillis), ' ')
	switch i % 6 {
	case 0:
		line = fmt.Appendf(line, "api INFO request=%d GET /v1/items/%d", i, p)
	case 1:
		line = fmt.Appendf(line, "worker WARN job=%d queue=mail attempt=%d", i, a)
	case 2:
		line = fmt.Appendf(line, "access src=192.0.2.%d GET /docs/%d 200", p, p)
	case 3:
		line = fmt.Appendf(line, "access src=198.51.100.%d POST /cart/%d 503", p, p)
	case 4:
		line = fmt.Appendf(line, "kernel WARN dev=vd%d block=%d io_retry", a, i)
	case 5:
		line = fmt.Appendf(line, "sshd INFO session=%d peer=203.0.113.%d opened", i, p)
	}
	line = append(line, " context="...)
	for j := 0; len(line) < 468; j++ {
		state := "ok"
		if (i+j)%3 == 0 {
			state = "retry"
		}
		line = fmt.Appendf(line, " hop=%d peer=10.0.%d.%d route=/svc/%d state=%s", j, (i+j)%31, 1+(i+7*j)%254, (i+j)%83, state)
	}
	return store.Row{TS: t, Line: string(line[:468])}
}

func checkCheckpointProcessMemory(t *testing.T, p *child) {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
	requireCheckpointOK(t, err)
	for line := range strings.SplitSeq(string(b), "\n") {
		value, ok := strings.CutPrefix(line, "VmHWM:")
		if !ok {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 2 || fields[1] != "kB" {
			t.Fatalf("invalid VmHWM: %q", line)
		}
		kib, err := strconv.ParseUint(fields[0], 10, 64)
		requireCheckpointOK(t, err)
		if kib == 0 || kib > 262144 {
			t.Fatalf("peak RSS = %d KiB, want 1–262144 KiB", kib)
		}
		t.Logf("peak RSS = %d KiB", kib)
		return
	}
	t.Fatal("missing VmHWM in process status")
}

// This developer check keeps the payload generator and HTTP driver identical
// when measuring the baseline and candidate on the same Linux filesystem.
// Set BOG_DURABLE_INGEST_LEG=baseline or candidate when using a pinned binary.
// Candidates can take the baseline's reported rate and allocation through
// BOG_DURABLE_INGEST_BASELINE_RATE and BOG_DURABLE_INGEST_BASELINE_BYTES.
// BOG_DURABLE_INGEST_SPACED=1 uses the default spacing of Python's json.dumps.
func TestSustainedCheckpointThroughput(t *testing.T) {
	if os.Getenv("BOG_DURABLE_INGEST_CHECK") != "1" {
		t.Skip("set BOG_DURABLE_INGEST_CHECK=1 to measure eight-writer durable ingest")
	}
	const seed, batch = 200_000, 1000
	const seedDeadline, ingestDeadline, coverageDeadline = 12 * time.Second, 15 * time.Second, 16 * time.Second
	total := 520_000
	writers := 8
	if value := os.Getenv("BOG_DURABLE_INGEST_WRITERS"); value != "" {
		var err error
		writers, err = strconv.Atoi(value)
		requireCheckpointOK(t, err)
		if writers < 1 || writers > standaloneIngestRequests {
			t.Fatalf("writer count %d exceeds standalone ingest limits", writers)
		}
	}
	if value := os.Getenv("BOG_DURABLE_INGEST_ROWS"); value != "" {
		var err error
		total, err = strconv.Atoi(value)
		requireCheckpointOK(t, err)
		if total <= seed || total%batch != 0 {
			t.Fatal("row count must exceed the seed and contain only whole batches")
		}
	}
	payloads := make([][]byte, total/batch)
	wantRows := make([][]store.Row, len(payloads))
	spaced := os.Getenv("BOG_DURABLE_INGEST_SPACED") == "1"
	for i := range payloads {
		rows := make([]store.Row, batch)
		for j := range rows {
			rows[j] = sustainedCheckpointRow(i*batch + j)
		}
		payloads[i] = encodeSustainedCheckpointBatch(rows, spaced)
		wantRows[i] = rows
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	dir := privateDataDir(t)
	var base string
	type observation struct {
		Selected  uint64  `json:"selected"`
		Packed    uint64  `json:"packed"`
		Committed *uint64 `json:"committed"`
	}
	type requestFailure struct {
		Batch int          `json:"batch"`
		Error string       `json:"error"`
		State *observation `json:"state,omitempty"`
	}
	result := struct {
		Leg             string          `json:"leg"`
		BinarySHA256    string          `json:"binary_sha256"`
		SeedACKs        int             `json:"seed_acks"`
		ExpectedSeed    int             `json:"expected_seed_acks"`
		TimedACKs       int             `json:"timed_acks"`
		ExpectedTimed   int             `json:"expected_timed_acks"`
		Seed            observation     `json:"seed"`
		Coverage        observation     `json:"coverage"`
		Eventual        *observation    `json:"eventual,omitempty"`
		RowsPerSecond   float64         `json:"rows_per_second"`
		Advances        int             `json:"advances_before_last_ack"`
		RefillP95Micros []int64         `json:"writer_refill_p95_us"`
		ExactInTime     int             `json:"exact_on_both_routes_within_one_second"`
		AllocatedBytes  int64           `json:"allocated_bytes"`
		FirstFailedGate string          `json:"first_failed_gate"`
		RequestFailure  *requestFailure `json:"first_failed_request,omitempty"`
	}{
		Leg: os.Getenv("BOG_DURABLE_INGEST_LEG"), ExpectedSeed: seed / batch, ExpectedTimed: (total - seed) / batch,
	}
	executable := os.Getenv("BOG_DURABLE_INGEST_EXECUTABLE")
	if result.Leg == "" {
		result.Leg = "in-process"
		if executable != "" {
			result.Leg = "external"
		}
	}
	stage := "startup"
	var firstFailure sync.Once
	fail := func(gate, format string, args ...any) {
		firstFailure.Do(func() { result.FirstFailedGate = gate })
		t.Errorf("%s: %s", gate, fmt.Sprintf(format, args...))
	}
	defer func() {
		if t.Failed() {
			firstFailure.Do(func() { result.FirstFailedGate = stage })
		}
		report, err := json.Marshal(result)
		requireCheckpointOK(t, err)
		t.Logf("sustained ingest evidence %s", report)
	}()
	path := executable
	if path == "" {
		path = os.Args[0]
	}
	digest, err := exec.CommandContext(ctx, "sha256sum", path).Output()
	requireCheckpointOK(t, err)
	fields := bytes.Fields(digest)
	if len(fields) == 0 || len(fields[0]) != 2*sha256.Size {
		t.Fatalf("unexpected binary digest: %q", digest)
	}
	result.BinarySHA256 = string(fields[0])
	c := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 20}}
	defer c.CloseIdleConnections()
	if executable != "" {
		probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		requireCheckpointOK(t, err)
		addr := probe.Addr().(*net.TCPAddr)
		requireCheckpointOK(t, probe.Close())
		p := startChildWithReapTimeout(t, 2*time.Second, executable, dir, addr.String(), "")
		client := newServiceClient(addr.String())
		defer client.http.CloseIdleConnections()
		health, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		waitForCrashTestHealth(t, health, client, p, addr.Port)
		stop()
		client.http.CloseIdleConnections()
		base = client.base
		defer func() {
			c.CloseIdleConnections()
			start := time.Now()
			if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
				fail("shutdown", "%v\n%s", err, p.logs.String())
			} else {
				t.Logf("SIGTERM to exit zero: %s", time.Since(start))
				if t.Failed() {
					t.Logf("child logs:\n%s", p.logs.String())
				}
			}
		}()
	} else {
		t.Logf("executable: in-process fixture (%s)", os.Args[0])
		// Go test can trace the publisher in-process. Keep the same query
		// budgets as the executable for the concurrent route observations.
		config, err := parseFlags(nil, io.Discard)
		requireCheckpointOK(t, err)
		s, err := openRetained(dir)
		requireCheckpointOK(t, err)
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if err := s.close(ctx); err != nil {
				fail("shutdown", "%v", err)
			}
		}()
		probe, err := s.root.Open(".")
		requireCheckpointOK(t, err)
		h, api := newReadyHandler(ctx, config, s, probe, false)
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if err := errors.Join(api.Close(ctx), probe.Close()); err != nil {
				fail("shutdown", "%v", err)
			}
		}()
		s.startMaintenance(false)
		defer s.stopMaintenance()
		server := httptest.NewServer(h)
		defer server.Close()
		base = server.URL
	}
	readStatus := func(ctx context.Context) (checkpointStatus, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/checkpointz", nil)
		if err != nil {
			return checkpointStatus{}, err
		}
		res, err := c.Do(req)
		if err != nil {
			return checkpointStatus{}, err
		}
		var status checkpointStatus
		if res.StatusCode != http.StatusOK {
			return checkpointStatus{}, errors.Join(fmt.Errorf("checkpointz: %s", res.Status), res.Body.Close())
		}
		err = json.NewDecoder(res.Body).Decode(&status)
		return status, errors.Join(err, res.Body.Close())
	}
	progress := func(ctx context.Context) (observation, error) {
		status, err := readStatus(ctx)
		if err != nil {
			return observation{}, err
		}
		sample := observation{Selected: status.Rows, Packed: status.PackedRows}
		// The atomically replaced WAL selector records the committed ordinal
		// independently of the HTTP endpoint's selected checkpoint. The
		// ordinary WAL's marker records only a byte position.
		data, err := os.ReadFile(filepath.Join(dir, wal.AuthorityName))
		if errors.Is(err, os.ErrNotExist) && status.Rows == 0 {
			return sample, nil
		}
		if err != nil {
			return sample, err
		}
		var record struct {
			Payload wal.Authority `json:"payload"`
		}
		if err := json.Unmarshal(data, &record); err != nil {
			return sample, err
		}
		sample.Committed = &record.Payload.CommittedOrdinal
		return sample, nil
	}
	observeUntil := func(ctx context.Context, rows uint64) (observation, error) {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		var last observation
		for ctx.Err() == nil {
			sample, err := progress(ctx)
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				return last, err
			}
			if ctx.Err() != nil {
				break
			}
			last = sample
			if sample.Selected == rows {
				return last, nil
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
			}
		}
		return last, fmt.Errorf("checkpoint at %d waiting for %d: %w", last.Selected, rows, ctx.Err())
	}

	var failedRequest sync.Once
	recordRequestFailure := func(gate string, batch int, format string, args ...any) {
		message := fmt.Sprintf(format, args...)
		fail(gate, "batch %d: %s", batch, message)
		failedRequest.Do(func() {
			result.RequestFailure = &requestFailure{Batch: batch, Error: message}
			probe, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			state, err := progress(probe)
			if err != nil {
				t.Logf("storage state after failed request: %v", err)
				return
			}
			result.RequestFailure.State = &state
		})
	}
	send := func(ctx context.Context, gate string, first, last, n int, ack func(int)) {
		t.Helper()
		var group sync.WaitGroup
		for writer := range n {
			group.Go(func() {
				client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
				defer client.CloseIdleConnections()
				var previousACK time.Time
				var refill []time.Duration
				collectRefill := n > 1
				requestCtx := ctx
				written := make(chan time.Time, 1)
				if collectRefill {
					requestCtx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
						WroteRequest: func(info httptrace.WroteRequestInfo) {
							if info.Err == nil {
								select {
								case written <- time.Now():
								default:
								}
							}
						},
					})
				}
				for i := first + writer; i < last; i += n {
					req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, base+"/ingest", bytes.NewReader(payloads[i]))
					if err != nil {
						recordRequestFailure(gate, i, "%v", err)
						return
					}
					req.GetBody = nil
					res, err := client.Do(req)
					if err != nil {
						recordRequestFailure(gate, i, "%v", err)
						return
					}
					b, err := io.ReadAll(res.Body)
					if err := errors.Join(err, res.Body.Close()); err != nil || res.StatusCode != http.StatusNoContent || len(b) != 0 {
						recordRequestFailure(gate, i, "%d %q %v", res.StatusCode, b, err)
						return
					}
					if collectRefill {
						var sent time.Time
						select {
						case sent = <-written:
						case <-ctx.Done():
							recordRequestFailure(gate, i, "waiting for request write: %v", ctx.Err())
							return
						}
						if !previousACK.IsZero() {
							refill = append(refill, sent.Sub(previousACK))
						}
						previousACK = time.Now()
					}
					if ack != nil {
						ack(i)
					}
				}
				if len(refill) != 0 {
					slices.Sort(refill)
					result.RefillP95Micros[writer] = refill[(95*len(refill)-1)/100].Microseconds()
				}
			})
		}
		group.Wait()
	}
	stage = "seed"
	seedStart := time.Now()
	seedCtx, stopSeed := context.WithTimeout(ctx, seedDeadline)
	defer stopSeed()
	send(seedCtx, stage, 0, seed/batch, 1, func(int) { result.SeedACKs++ })
	result.Seed, err = observeUntil(seedCtx, seed)
	if err != nil || result.SeedACKs != result.ExpectedSeed {
		t.Fatalf("seed completed empty 204s=%d/%d after %s: %v",
			result.SeedACKs, result.ExpectedSeed, time.Since(seedStart), err)
	}
	stopSeed()
	t.Logf("seed checkpoint at %d after %s", seed, time.Since(seedStart))
	stage = "tail readiness"
	query := func(ctx context.Context, first, end time.Time, contains string) ([]store.Row, error) {
		params := url.Values{"start": {first.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}}
		if contains != "" {
			params.Set("contains", contains)
		} else {
			params.Set("limit", strconv.Itoa(batch))
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/query?"+params.Encode(), nil)
		if err != nil {
			return nil, err
		}
		res, err := c.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(res.Body)
		if err := errors.Join(err, res.Body.Close()); err != nil {
			return nil, err
		}
		if res.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("query: %s %s", res.Status, body)
		}
		if len(body) == 0 {
			return nil, nil
		}
		return store.Decode(body)
	}
	checkQueries := os.Getenv("BOG_DURABLE_INGEST_QUERY") == "1"
	acks, arrivals := make([]time.Time, len(payloads)), make([]time.Time, total)
	var liveRows atomic.Int64
	var liveDone chan error
	var stopLive context.CancelFunc
	if os.Getenv("BOG_DURABLE_INGEST_LIVE") == "1" {
		var liveCtx context.Context
		liveCtx, stopLive = context.WithCancel(ctx)
		defer stopLive()
		deadline := time.AfterFunc(2*time.Second, stopLive)
		defer deadline.Stop()
		req, err := http.NewRequestWithContext(liveCtx, http.MethodGet, base+"/tail", nil)
		requireCheckpointOK(t, err)
		res, err := c.Do(req)
		requireCheckpointOK(t, err)
		if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("tail: %d %v; close: %v", res.StatusCode, res.Header, res.Body.Close())
		}
		reader := bufio.NewReader(res.Body)
		for _, want := range []string{"event: ready\n", "\n"} {
			ready, err := reader.ReadString('\n')
			if err != nil || ready != want {
				t.Fatalf("tail ready: got %q, want %q (%v); close: %v", ready, want, err, res.Body.Close())
			}
		}
		if !deadline.Stop() || liveCtx.Err() != nil {
			t.Fatalf("tail readiness exceeded two seconds; close: %v", res.Body.Close())
		}
		liveDone = make(chan error, 1)
		go func() {
			scan := bufio.NewScanner(reader)
			for scan.Scan() {
				if data, ok := bytes.CutPrefix(scan.Bytes(), []byte("data: ")); ok {
					if checkQueries {
						err := store.VisitDecoded(data, func(row store.Row) error {
							i := int(row.TS.Sub(packedJourneyStart) / time.Millisecond)
							if i < seed || i >= total || row != wantRows[i/batch][i%batch] || !arrivals[i].IsZero() {
								return fmt.Errorf("unexpected or duplicate tail row: %+v", row)
							}
							arrivals[i] = time.Now()
							return nil
						})
						if err != nil {
							liveDone <- errors.Join(err, res.Body.Close())
							return
						}
					}
					liveRows.Add(1)
				}
			}
			liveDone <- errors.Join(scan.Err(), res.Body.Close())
		}()
	}

	pollCtx, stopPoll := context.WithCancel(ctx)
	defer stopPoll()
	type advance struct {
		rows uint64
		at   time.Time
	}
	advances := make(chan []advance, 1)
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		var values []advance
		last, lastPacked := uint64(seed), result.Seed.Packed
		probe := 0
		for {
			select {
			case <-tick.C:
				status, err := readStatus(pollCtx)
				rows := status.Rows
				if err != nil && pollCtx.Err() == nil {
					fail("checkpoint polling", "%v", err)
				}
				if rows > last && status.PackedRows > lastPacked {
					values = append(values, advance{rows, time.Now()})
					last, lastPacked = rows, status.PackedRows
				}
				if checkQueries {
					i := probe / 2 % 100
					sum := sha256.Sum256(strconv.AppendInt([]byte("7.5/"), int64(i), 10))
					key := fmt.Sprintf("%x", sum[4:12])
					hit := probe%2 == 0
					if !hit {
						key = "missing-7.5"
					}
					got, err := query(pollCtx, packedJourneyStart, packedJourneyStart.Add(time.Second), key)
					if pollCtx.Err() == nil && (err != nil || hit && (len(got) != 1 || got[0] != wantRows[0][i]) || !hit && len(got) != 0) {
						fail("seed query", "row %d, hit %t: %v %v", i, hit, got, err)
					}
					probe++
				}
			case <-pollCtx.Done():
				advances <- values
				return
			}
		}
	}()
	var queries sync.WaitGroup
	var visible atomic.Int64
	queryVisible := make([]bool, len(payloads))
	var queryFailure sync.Once
	completed := make(chan int, len(payloads)-seed/batch)
	if checkQueries && liveDone != nil {
		for range 7 {
			queries.Go(func() {
				for i := range completed {
					want := wantRows[i]
					got, err := query(ctx, want[0].TS, want[batch-1].TS.Add(time.Millisecond), "")
					if err != nil || !slices.Equal(got, want) {
						queryFailure.Do(func() {
							fail("raw visibility", "batch %d: %d rows (want %d), %v", i, len(got), len(want), err)
						})
						continue
					}
					if time.Since(acks[i]) <= time.Second {
						queryVisible[i] = true
						visible.Add(batch)
					}
				}
			})
		}
	}
	stage = "timed ingest"
	timedCtx, timedTask := trace.NewTask(ctx, "sustained-ingest")
	start := time.Now()
	ingestCtx, stopIngest := context.WithTimeout(ctx, ingestDeadline)
	result.RefillP95Micros = make([]int64, writers)
	send(ingestCtx, stage, seed/batch, len(payloads), writers, func(i int) {
		acks[i] = time.Now()
		if checkQueries && liveDone != nil {
			completed <- i
		}
	})
	stopIngest()
	lastACK := start
	var timeline []time.Time
	for _, at := range acks[seed/batch:] {
		if !at.IsZero() {
			timeline = append(timeline, at)
			if at.After(lastACK) {
				lastACK = at
			}
		}
	}
	slices.SortFunc(timeline, time.Time.Compare)
	var ackProgress, selected []string
	for i, at := range timeline {
		if i == 0 || (i+1)%100 == 0 || i+1 == len(timeline) {
			ackProgress = append(ackProgress, fmt.Sprintf("%d@%s", (i+1)*batch, at.Sub(start).Round(time.Millisecond)))
		}
	}
	elapsed := lastACK.Sub(start)
	close(completed)
	stopPoll()
	for _, sample := range <-advances {
		if !sample.at.After(lastACK) {
			selected = append(selected, fmt.Sprintf("%d@%s", sample.rows, sample.at.Sub(start).Round(time.Millisecond)))
		}
	}
	var rate float64
	if elapsed > 0 {
		rate = float64(len(timeline)*batch) / elapsed.Seconds()
	}
	if trace.IsEnabled() {
		trace.Logf(timedCtx, "ingest.last-ack", "rows=%d elapsed=%s", len(timeline)*batch, elapsed)
	}
	timedTask.End()
	t.Logf("durable ingest %.0f rows/s in %s, completed empty 204s=%d/%d, ACK timeline %v, checkpoint advances before last ACK %v",
		rate, elapsed, len(timeline), len(acks)-seed/batch, ackProgress, selected)
	result.TimedACKs, result.RowsPerSecond, result.Advances = len(timeline), rate, len(selected)
	fullACKs := result.TimedACKs == result.ExpectedTimed
	if !fullACKs {
		fail(stage, "acknowledged %d/%d requests", result.TimedACKs, result.ExpectedTimed)
	} else if liveDone != nil && total == 2_200_000 && (len(selected) < 2 || rate < 1_152_865) {
		fail("throughput and checkpoint advances", "got %.0f durable rows/s and %d advances", rate, len(selected))
	}
	if reference := os.Getenv("BOG_DURABLE_INGEST_BASELINE_RATE"); reference != "" {
		baseline, err := strconv.ParseFloat(reference, 64)
		if err != nil || !(baseline > 0) {
			fail("baseline rate", "invalid reference %q", reference)
		} else if rate <= 2*baseline {
			fail("throughput ratio", "%.0f rows/s must exceed twice %.0f rows/s", rate, baseline)
		}
	}

	type coverageResult struct {
		observation
		elapsed time.Duration
		err     error
	}
	observed := make(chan coverageResult, 1)
	go func() {
		deadline := lastACK.Add(coverageDeadline)
		if !fullACKs {
			deadline = start.Add(ingestDeadline + coverageDeadline)
		}
		finalCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		sample, err := observeUntil(finalCtx, uint64(total))
		observed <- coverageResult{sample, time.Since(lastACK), err}
	}()

	if liveDone != nil {
		select {
		case err := <-liveDone:
			fail("tail visibility", "ended after %d rows: %v", liveRows.Load(), err)
		case <-time.After(time.Until(lastACK.Add(time.Second))):
			t.Logf("tail received %d rows within one second of the last ACK", liveRows.Load())
			stopLive()
			if err := <-liveDone; err != nil && !errors.Is(err, context.Canceled) {
				fail("tail visibility", "%v", err)
			}
		}
	}
	queries.Wait()
	if checkQueries && liveDone != nil {
		timely, both := 0, 0
		for i, at := range arrivals[seed:] {
			b := (seed + i) / batch
			if !acks[b].IsZero() && !at.IsZero() && at.Sub(acks[b]) <= time.Second {
				timely++
				if queryVisible[b] {
					both++
				}
			}
		}
		ackedRows := len(timeline) * batch
		result.ExactInTime = both
		t.Logf("exact within one second of ACK: tail=%d raw=%d both=%d out of %d", timely, visible.Load(), both, ackedRows)
		if both*100 < ackedRows*99 {
			fail("joint visibility", "fewer than 99%% of acknowledged rows visible within one second")
		}
	}
	stage = "coverage"
	coverage := <-observed
	result.Coverage = coverage.observation
	t.Logf("coverage observation after %s from last ACK: %v", coverage.elapsed, coverage.err)
	if !fullACKs {
		return
	}
	if coverage.err != nil {
		fail("16-second coverage deadline", "%v", coverage.err)
		// Record eventual completion separately so it cannot replace the
		// last observation made inside the deadline.
		eventual, err := observeUntil(ctx, uint64(total))
		result.Eventual = &eventual
		requireCheckpointOK(t, err)
	}
	t.Logf("checkpoint reached %d rows after %s from the last ACK", total, time.Since(lastACK))
	stage = "allocation"
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	allocated, classes := packedAllocation(t, dir)
	du, err := exec.CommandContext(ctx, "du", "-s", "-B1", dir).Output()
	requireCheckpointOK(t, err)
	fields = bytes.Fields(du)
	if len(fields) != 2 {
		t.Fatalf("unexpected du output: %q", du)
	}
	result.AllocatedBytes, err = strconv.ParseInt(string(fields[0]), 10, 64)
	requireCheckpointOK(t, err)
	t.Logf("allocated %d bytes by class: %v; du: %d", allocated, classes, result.AllocatedBytes)
	if reference := os.Getenv("BOG_DURABLE_INGEST_BASELINE_BYTES"); reference != "" {
		baseline, err := strconv.ParseInt(reference, 10, 64)
		if err != nil || baseline <= 0 {
			fail("baseline allocation", "invalid reference %q", reference)
		} else if float64(result.AllocatedBytes)/float64(baseline) > 1.10 {
			fail("allocation ratio", "%d bytes exceeds 110%% of %d bytes", result.AllocatedBytes, baseline)
		}
	}
}

func TestEncodedQueryPageUsesWholeCapturedFrame(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
	appendRows := func(first int, spaced bool) []store.Row {
		rows := make([]store.Row, 1000)
		for i := range rows {
			rows[i] = sustainedCheckpointRow(first + i)
		}
		batch, err := store.DecodeValidatedBatch(encodeSustainedCheckpointBatch(rows, spaced))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))
		return rows
	}
	first := appendRows(0, false)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(first))}))
	tail := appendRows(len(first), true)

	req := httpapi.PageRequest{
		Filter: httpapi.PageFilter{Start: tail[0].TS, End: tail[len(tail)-1].TS.Add(time.Millisecond)},
		Limit:  1000, LastPositionOnly: true, EncodedBytes: store.MaxBatch,
	}
	page, err := s.Page(ctx, req, nil)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.Release(page.Capture)) }()
	var expected bytes.Buffer
	encoder := json.NewEncoder(&expected)
	for _, row := range tail {
		requireCheckpointOK(t, encoder.Encode(row))
	}
	if !bytes.Equal(page.Encoded, expected.Bytes()) || page.EncodedCount != len(tail) || page.More || len(page.Rows) != 0 {
		t.Fatalf("whole-frame page = %d bytes, %d encoded rows, %d decoded rows, more=%t", len(page.Encoded), page.EncodedCount, len(page.Rows), page.More)
	}
	// The in-flight response keeps its verified buffer through cutover and
	// a later request that also acquires a reusable buffer.
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(first) + len(tail))}))
	later := appendRows(len(first)+len(tail), false)
	laterReq := req
	laterReq.Filter.Start, laterReq.Filter.End = later[0].TS, later[len(later)-1].TS.Add(time.Millisecond)
	newPage, err := s.Page(ctx, laterReq, nil)
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, s.Release(newPage.Capture))
	if newPage.EncodedCount != len(later) || !bytes.Equal(page.Encoded, expected.Bytes()) {
		t.Fatal("new WAL capture changed the in-flight encoded response")
	}
	req.Filter.Start = first[0].TS
	mixed, err := s.Page(ctx, req, nil)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.Release(mixed.Capture)) }()
	if mixed.Encoded != nil || len(mixed.Rows) != len(first) || !mixed.More {
		t.Fatalf("mixed page = %d encoded bytes, %d decoded rows, more=%t", len(mixed.Encoded), len(mixed.Rows), mixed.More)
	}
	for i, row := range mixed.Rows {
		if row.Row != first[i] {
			t.Fatalf("mixed row %d = %+v, want %+v", i, row.Row, first[i])
		}
	}
}

func encodeSustainedCheckpointBatch(rows []store.Row, spaced bool) []byte {
	if !spaced {
		return encodePackedJourneyBatch(rows)
	}
	var payload []byte
	for _, row := range rows {
		payload = append(payload, `{"ts": "`...)
		payload = row.TS.AppendFormat(payload, "2006-01-02T15:04:05.000Z")
		payload = append(payload, `", "line": `...)
		payload = strconv.AppendQuote(payload, row.Line)
		payload = append(payload, '}', '\n')
	}
	return payload
}

func sustainedCheckpointRow(i int) store.Row {
	ts := packedJourneyStart.Add(time.Duration(i) * time.Millisecond)
	sum := sha256.Sum256(strconv.AppendInt([]byte("7.5/"), int64(i), 10))
	b, c, d := binary.BigEndian.Uint32(sum[4:]), binary.BigEndian.Uint32(sum[8:]), binary.BigEndian.Uint32(sum[12:])
	ip := net.IP(sum[:4]).String()
	key := fmt.Sprintf("%08x%08x", b, c)
	u := b % 65536
	var line string
	switch i % 4 {
	case 0:
		line = fmt.Sprintf("Jan 2 00:%02d:%02d edge sshd[%d]: %s password for u%s from %s port 2222 ssh2",
			ts.Minute(), ts.Second(), u, [...]string{"Accepted", "Failed"}[d%2], key, ip)
	case 1:
		line = fmt.Sprintf("%s - - [02/Jan/2026:00:%02d:%02d +0000] \"GET /api/%d/%s HTTP/1.1\" 200 %d",
			ip, ts.Minute(), ts.Second(), u, key, d)
	case 2:
		line = fmt.Sprintf("systemd[%d]: unit=svc-%s state=ready elapsed_ms=%d peer=%s", u, key, d, ip)
	case 3:
		line = fmt.Sprintf("dfs.DataNode: received blk_-%d from /%s:50010 pool=%s seq=%d", d, ip, key, u)
	}
	return store.Row{TS: ts, Line: line}
}
