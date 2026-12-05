package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	jsonv2 "encoding/json/v2"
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
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestStandaloneBackfillVisibility(t *testing.T) {
	const writers = 32
	seedRows := 32_000
	batchRows := 256
	rounds, sampleEvery := 4, 2
	pacing := 100 * time.Millisecond
	latencyCheck := os.Getenv("BOG_BACKFILL_LATENCY_CHECK") == "1"
	fullBackfill := os.Getenv("BOG_BACKFILL_J1") == "1"
	mixedFixture := os.Getenv("BOG_BACKFILL_FIXTURE")
	archiveEnabled := os.Getenv("BOG_BACKFILL_ARCHIVE") == "1"
	tracing := os.Getenv("BOG_BACKFILL_TRACE") == "1"
	minimumRate := 2_200_000
	if archiveEnabled {
		if mixedFixture == "" || tracing {
			t.Fatal("archive backfill needs BOG_BACKFILL_FIXTURE and the shipped listener")
		}
		if value := os.Getenv("BOG_BACKFILL_VL_RATE"); value != "" {
			rate, err := strconv.Atoi(value)
			requireCheckpointOK(t, err)
			if rate <= 0 {
				t.Fatal("BOG_BACKFILL_VL_RATE must be positive")
			}
			minimumRate = max(minimumRate, rate)
		}
	}
	epoch := eventEpoch
	fixtureRow := backfillVisibilityRow
	if latencyCheck {
		rounds, sampleEvery = 20, 4
	}
	if fullBackfill {
		seedRows, batchRows, rounds, sampleEvery, pacing = 0, 1000, 64, 8, 0
		epoch = time.Now().UTC().Truncate(24 * time.Hour)
		fixtureRow = func(i int, live bool) (store.Row, string) {
			return fullBackfillRow(epoch, i, live)
		}
	}
	var payloads [][]byte
	if mixedFixture != "" {
		if fullBackfill || latencyCheck {
			t.Fatal("select one backfill fixture")
		}
		seedRows, batchRows, sampleEvery, pacing = 0, 1000, 8, 0
		payloads = readBackfillBatches(t, mixedFixture, batchRows)
		if len(payloads) != 1000 {
			t.Fatalf("mixed Loghub fixture contains %d batches, want 1000", len(payloads))
		}
		rounds = (len(payloads) + writers - 1) / writers
		first, err := store.DecodeIngest(payloads[0])
		requireCheckpointOK(t, err)
		epoch = first[0].TS.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
	}
	bulkBackfill := fullBackfill || mixedFixture != ""
	var readerPause time.Duration
	if value := os.Getenv("BOG_BACKFILL_TAIL_PAUSE"); value != "" {
		var err error
		readerPause, err = time.ParseDuration(value)
		requireCheckpointOK(t, err)
		if readerPause <= 0 {
			t.Fatal("BOG_BACKFILL_TAIL_PAUSE must be positive")
		}
	}
	var mixed []string
	if dir := os.Getenv("BOG_BACKFILL_LOGHUB"); dir != "" {
		if mixedFixture != "" {
			t.Fatal("select one mixed Loghub fixture")
		}
		for _, name := range []string{"OpenSSH_2k.log", "Apache_2k.log", "Linux_2k.log", "HDFS_2k.log"} {
			data, err := os.ReadFile(filepath.Join(dir, name))
			requireCheckpointOK(t, err)
			for line := range strings.SplitSeq(string(data), "\n") {
				if line != "" {
					mixed = append(mixed, line)
				}
			}
		}
		if len(mixed) == 0 {
			t.Fatal("empty Loghub fixture")
		}
		batchRows, rounds, sampleEvery, pacing = 1000, 32, 8, 0
	}
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	var client serviceClient
	var child *child
	dir := privateDataDir(t)
	if tracing {
		client.base = traceBackfillListener(t)
	} else {
		binary := os.Getenv("BOG_BACKFILL_BINARY")
		if binary == "" {
			binary = buildVolumeTestBinary(t)
		}
		if latencyCheck || bulkBackfill {
			digest, err := exec.CommandContext(t.Context(), "sha256sum", binary).Output()
			requireCheckpointOK(t, err)
			t.Logf("binary %s", strings.TrimSpace(string(digest)))
		}
		flags := []string{"-ocsf=true"}
		if archiveEnabled {
			setRemoteArchiveTestEnv(t)
			objects := httptest.NewServer(&archiveObjectServer{t: t, objects: make(map[string][]byte)})
			t.Cleanup(objects.Close)
			flags = append(flags, "-archive-url", objects.URL+"/logs/test")
		}
		client, child = startMetricsServer(t, binary, dir, flags...)
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("listener log:\n%s", child.logs.String())
			}
		})
	}
	timeout := 2 * time.Second
	if bulkBackfill {
		timeout = 3 * time.Second
	}
	client.http = &http.Client{Timeout: timeout, Transport: &http.Transport{MaxIdleConnsPerHost: writers + 4}}
	t.Cleanup(client.http.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	exchange := func(ctx context.Context, method, path string, data []byte) ([]byte, int, error) {
		req, err := http.NewRequestWithContext(ctx, method, client.base+path, bytes.NewReader(data))
		if err != nil {
			return nil, 0, err
		}
		res, err := client.http.Do(req)
		if err != nil {
			return nil, 0, err
		}
		body, err := io.ReadAll(res.Body)
		return body, res.StatusCode, errors.Join(err, res.Body.Close())
	}
	request := func(ctx context.Context, method, path string, data []byte, status int) ([]byte, error) {
		body, code, err := exchange(ctx, method, path, data)
		if err != nil {
			return nil, err
		}
		if code != status || status == http.StatusNoContent && len(body) != 0 {
			return nil, fmt.Errorf("%s: HTTP %d %q", path, code, body)
		}
		return body, nil
	}
	seed := make([]store.Row, seedRows)
	for i := range seed {
		seed[i], _ = backfillVisibilityRow(i, false)
	}
	for batch := range slices.Chunk(seed, 1000) {
		_, err := request(ctx, http.MethodPost, "/ingest", encodeBackfillBatch(batch), http.StatusNoContent)
		requireCheckpointOK(t, err)
	}
	if seedRows != 0 && child != nil {
		if got := waitForCrashCheckpoint(t, ctx, client, child, uint64(seedRows)); got != uint64(seedRows) {
			t.Fatalf("checkpoint covers %d rows, want %d", got, seedRows)
		}
	} else if seedRows != 0 {
		for {
			body, err := request(ctx, http.MethodGet, "/checkpointz", nil, http.StatusOK)
			requireCheckpointOK(t, err)
			var status checkpointStatus
			requireCheckpointOK(t, json.Unmarshal(body, &status))
			if status.Rows == uint64(seedRows) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if payloads == nil {
		payloads = make([][]byte, writers*rounds)
	}
	rows := make([]store.Row, len(payloads)*batchRows)
	for b, payload := range payloads {
		batch := rows[b*batchRows : (b+1)*batchRows]
		if mixedFixture != "" {
			decoded, err := store.DecodeIngest(payload)
			requireCheckpointOK(t, err)
			if len(decoded) != batchRows {
				t.Fatalf("mixed batch %d contained %d rows", b, len(decoded))
			}
			copy(batch, decoded)
			continue
		}
		for i := range batch {
			batch[i], _ = fixtureRow(seedRows+b*batchRows+i, b%writers == writers-1)
			if len(mixed) != 0 && i != 0 {
				batch[i].Line = mixed[(b*batchRows+i)%len(mixed)]
			}
		}
		if fullBackfill || latencyCheck {
			payloads[b] = encodeBackfillBatch(batch)
		} else {
			payloads[b] = encodeCheckpointBatch(t, batch)
		}
	}
	if latencyCheck || bulkBackfill {
		digest := sha256.New()
		for _, payload := range payloads {
			digest.Write(payload)
		}
		sum := fmt.Sprintf("%x", digest.Sum(nil))
		t.Logf("fixture SHA-256 %s, writers %d, durable, fresh store", sum, writers)
		trace.Log(t.Context(), "backfill.fixture", sum)
	}

	// Keep the tail socket separate from the two-second request timeout.
	tailCtx, stopTail := context.WithCancel(ctx)
	defer stopTail()
	req, err := http.NewRequestWithContext(tailCtx, http.MethodGet, client.base+"/tail", nil)
	requireCheckpointOK(t, err)
	tailClient := &http.Client{Transport: client.http.Transport}
	readyTimeout := time.AfterFunc(5*time.Second, stopTail)
	defer readyTimeout.Stop()
	res, err := tailClient.Do(req)
	requireCheckpointOK(t, err)
	tail := backfillTailProbe{
		epoch: epoch, rows: rows, seedRows: seedRows, batchRows: batchRows,
		arrivals: make([]time.Time, len(rows)), appendOrder: make([]int, 0, len(rows)),
		lastFrame: backfillTailFrame{ordinal: -1, batch: -1, row: -1},
	}
	scan := newBackfillSSEScanner(&backfillTailReader{ctx: tailCtx, body: res.Body, probe: &tail})
	if res.StatusCode != http.StatusOK || !scan.Scan() || scan.Text() != "event: ready" || !readyTimeout.Stop() {
		t.Fatalf("tail did not become ready: %s %q, scan: %v; close: %v", res.Status, scan.Text(), scan.Err(), res.Body.Close())
	}
	tailComplete, tailDone := make(chan struct{}), make(chan struct{})
	acks := make([]time.Time, len(payloads))
	var started time.Time
	var tailErr error
	var tailStop string
	witness := store.Row{TS: epoch, Line: "after full backfill tail delivery"}
	var finalWitness *store.Row
	if !bulkBackfill {
		finalWitness = &witness
	}
	go func() {
		defer close(tailDone)
		tailStop, tailErr = tail.read(tailCtx, scan, finalWitness, readerPause, tailComplete)
		if err := res.Body.Close(); err != nil {
			if tailErr == nil {
				tailStop = "close-error"
			}
			tailErr = errors.Join(tailErr, err)
		}
		if trace.IsEnabled() {
			frame := tail.lastFrame
			var age time.Duration
			if !frame.at.IsZero() {
				age = time.Since(frame.at)
			}
			trace.Logf(ctx, "backfill.client-tail-stop",
				"reason=%s received=%d ordinal=%d batch=%d row=%d frame-age-ns=%d error=%v",
				tailStop, len(tail.appendOrder), frame.ordinal, frame.batch, frame.row, age.Nanoseconds(), tailErr)
		}
	}()
	defer func() {
		stopTail()
		<-tailDone
		if !started.IsZero() {
			tail.report(t, ctx, started, acks, writers, tailStop, tailErr)
		}
	}()

	type observation struct {
		probeWait, dispatch, firstByte, delivery, full time.Duration
		lag                                            time.Duration
		completed                                      time.Time
	}
	type samplePoint struct {
		index      int
		row        store.Row
		raw, event *[]observation
	}
	var rawRecent, eventRecent, rawRetained, eventRetained []observation
	var sampleMu sync.Mutex
	probes := make(chan int, len(payloads))
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for b := range probes {
				points := []samplePoint{
					{seedRows + b*batchRows, rows[b*batchRows], &rawRecent, &eventRecent},
				}
				if seedRows != 0 {
					points = append(points, samplePoint{2 * b, seed[2*b], &rawRetained, &eventRetained})
				}
				for _, point := range points {
					for _, route := range []string{"/query", "/events"} {
						index := point.index
						_, user := fixtureRow(index, false)
						row := point.row
						if mixedFixture != "" {
							user = "witness" + strconv.Itoa(b)
							if route == "/query" {
								index++
								row = rows[index]
							}
						}
						params := url.Values{
							"start": {row.TS.Format(time.RFC3339Nano)}, "end": {row.TS.Add(time.Microsecond).Format(time.RFC3339Nano)}, "limit": {"2"},
						}
						samples := point.raw
						if !latencyCheck && !bulkBackfill {
							params.Set("contains", user)
						}
						if route == "/events" {
							params.Del("contains")
							params.Set("class_uid", "3002")
							params.Set("user.name", user)
							params.Set("status_id", "1")
							samples = point.event
						}
						start := time.Now()
						var wrote, first atomic.Int64
						queryCtx, task := trace.NewTask(ctx, "backfill client "+route)
						traced := httptrace.WithClientTrace(queryCtx, &httptrace.ClientTrace{
							WroteRequest: func(httptrace.WroteRequestInfo) {
								wrote.Store(int64(time.Since(start)))
								trace.Log(queryCtx, "backfill.client", "request written")
							},
							GotFirstResponseByte: func() {
								first.Store(int64(time.Since(start)))
								trace.Log(queryCtx, "backfill.client", "first response byte")
							},
						})
						path := route + "?" + params.Encode()
						body, status, err := exchange(traced, http.MethodGet, path, nil)
						for mixedFixture != "" && err == nil && (status == http.StatusServiceUnavailable || status == http.StatusOK && len(body) == 0) &&
							time.Until(acks[b].Add(time.Second)) > 10*time.Millisecond {
							timer := time.NewTimer(10 * time.Millisecond)
							select {
							case <-queryCtx.Done():
								timer.Stop()
								err = queryCtx.Err()
							case <-timer.C:
								body, status, err = exchange(traced, http.MethodGet, path, nil)
							}
						}
						now := time.Now()
						task.End()
						if err != nil || status != http.StatusOK {
							t.Errorf("batch %d %s: HTTP %d %q (%v)", b, route, status, body, err)
							continue
						}
						dec := json.NewDecoder(bytes.NewReader(body))
						var event struct {
							Class  int `json:"class_uid"`
							Status int `json:"status_id"`
							User   map[string]string
							Source struct{ IP string } `json:"src_endpoint"`
						}
						var result struct {
							store.Row
							Event json.RawMessage
						}
						if err := dec.Decode(&result); err != nil || !result.TS.Equal(row.TS) || result.Line != row.Line || dec.Decode(new(json.RawMessage)) != io.EOF {
							t.Errorf("batch %d %s: want one exact row %+v, got %q (%v)", b, route, row, body, err)
							continue
						}
						if route == "/events" {
							_, addr, ok := strings.Cut(point.row.Line, " from ")
							ip, _, _ := strings.Cut(addr, " ")
							if err := json.Unmarshal(result.Event, &event); err != nil || !ok || event.Class != 3002 || event.Status != 1 || event.User["name"] != user || event.Source.IP != ip {
								t.Errorf("batch %d: wrong event %s (%v)", b, result.Event, err)
								continue
							}
						}
						lag := max(0, now.Sub(acks[b]))
						if lag > time.Second && (mixedFixture == "" || b < writers) {
							t.Errorf("batch %d %s took %s from ACK to full result", b, route, lag)
						}
						if trace.IsEnabled() {
							trace.Logf(ctx, "backfill.client-search", "batch=%d route=%s row=%d lag-ns=%d",
								b, route, index, lag.Nanoseconds())
						}
						sampleMu.Lock()
						dispatch, firstByte := time.Duration(wrote.Load()), time.Duration(first.Load())
						full := now.Sub(start)
						*samples = append(*samples, observation{
							probeWait: start.Sub(acks[b]), dispatch: dispatch, firstByte: max(0, firstByte-dispatch),
							delivery: max(0, full-firstByte), full: full, lag: lag, completed: now,
						})
						sampleMu.Unlock()
					}
				}
			}
		})
	}
	var intake, ready sync.WaitGroup
	ready.Add(writers)
	begin := make(chan struct{})
	for w := range writers {
		intake.Go(func() {
			ready.Done()
			<-begin
			for j := range rounds {
				start, b := time.Now(), w+j*writers
				if b >= len(payloads) {
					return
				}
				ingestCtx := traceBackfillUpload(ctx, b, len(payloads[b]))
				if _, err := request(ingestCtx, http.MethodPost, "/ingest", payloads[b], http.StatusNoContent); err != nil {
					t.Errorf("batch %d (%d bytes): %v", b, len(payloads[b]), err)
					return
				}
				acks[b] = time.Now()
				if trace.IsEnabled() {
					trace.Logf(ctx, "backfill.client-ack", "batch=%d age-ns=%d", b, time.Since(acks[b]).Nanoseconds())
				}
				if j%sampleEvery == 0 {
					probes <- b
				}
				if j+1 != rounds && pacing != 0 {
					timer := time.NewTimer(time.Until(start.Add(pacing)))
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			}
		})
	}
	ready.Wait()
	if bulkBackfill {
		pid := os.Getpid()
		if child != nil {
			pid = child.cmd.Process.Pid
		}
		logBackfillCPU(t, ctx, pid, "before")
		defer logBackfillCPU(t, ctx, pid, "after")
	}
	started = time.Now()
	close(begin)
	intake.Wait()
	var last time.Time
	var accepted int
	for _, at := range acks {
		if !at.IsZero() {
			accepted++
		}
		if at.After(last) {
			last = at
		}
	}
	close(probes)
	elapsed := time.Since(started)
	if !last.IsZero() {
		elapsed = last.Sub(started)
	}
	rate := float64(accepted*batchRows) / elapsed.Seconds()
	t.Logf("%d/%d batches acknowledged, expected durable ordinal %d, in %s (%.0f rows/s)",
		accepted, len(payloads), seedRows+accepted*batchRows, elapsed, rate)
	if archiveEnabled && rate < float64(minimumRate) {
		t.Errorf("durable rate %.0f rows/s fell below the required %d rows/s", rate, minimumRate)
	}
	if accepted == len(payloads) {
		allowance := 3 * time.Second
		if archiveEnabled {
			allowance = time.Second
		}
		deadline := last.Add(allowance)
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case <-tailComplete:
		case <-tailDone: // The joined result below reports the read failure and row counts.
		case <-timer.C:
			stopTail()
			<-tailDone
		}
		if len(tail.appendOrder) != len(rows) || tail.arrivals[tail.appendOrder[len(rows)-1]].After(deadline) {
			t.Errorf("tail did not deliver every row within %s of the last receipt", allowance)
		}
		if !bulkBackfill && !t.Failed() {
			if _, err := request(ctx, http.MethodPost, "/ingest", encodeCheckpointBatch(t, []store.Row{witness}), http.StatusNoContent); err != nil {
				t.Error(err)
			} else {
				select {
				case <-tailDone:
				case <-timer.C:
					t.Error("tail did not deliver the first row appended after catch-up")
				}
			}
		}
	}
	readers.Wait()
	if accepted != len(payloads) {
		t.Errorf("received %d complete intake acknowledgments, want %d", accepted, len(payloads))
		return
	}
	if bulkBackfill && elapsed > 12*time.Second {
		t.Fatalf("full intake took %s", elapsed)
	}
	if latencyCheck {
		body, err := request(ctx, http.MethodGet, "/metrics", nil, http.StatusOK)
		requireCheckpointOK(t, err)
		for line := range strings.SplitSeq(string(body), "\n") {
			if strings.HasPrefix(line, "bog_search_duration_seconds_bucket{") &&
				strings.Contains(line, `result="match"`) &&
				(strings.Contains(line, `le="0.001"`) || strings.Contains(line, `le="0.01"`)) {
				t.Log(line)
			}
		}
	}
	p95 := func(samples []observation, phase func(observation) time.Duration) time.Duration {
		values := make([]time.Duration, len(samples))
		for i, sample := range samples {
			values[i] = phase(sample)
		}
		slices.Sort(values)
		return values[(95*len(values)+99)/100-1]
	}
	for _, surface := range []struct {
		name     string
		samples  []observation
		target   time.Duration
		retained bool
	}{
		{"recent raw", rawRecent, time.Millisecond, false}, {"recent OCSF", eventRecent, 10 * time.Millisecond, false},
		{"retained raw", rawRetained, 0, true}, {"retained OCSF", eventRetained, 0, true},
	} {
		if seedRows == 0 && surface.retained {
			continue
		}
		want := 0
		for b := range payloads {
			if (b/writers)%sampleEvery == 0 {
				want++
			}
		}
		if len(surface.samples) != want {
			t.Fatalf("%s returned %d exact results, want %d", surface.name, len(surface.samples), want)
		}
		if !slices.ContainsFunc(surface.samples, func(o observation) bool { return o.completed.Before(last) }) {
			t.Errorf("%s returned no complete results during intake", surface.name)
		}
		if mixedFixture != "" {
			var timely int
			var worst time.Duration
			for _, sample := range surface.samples {
				worst = max(worst, sample.lag)
				if sample.lag <= time.Second {
					timely++
				}
			}
			t.Logf("%s: %d/%d exact results within one second, maximum lag %s", surface.name, timely, want, worst)
			if timely*100 < want*99 {
				t.Errorf("%s fell below 99%% timely results", surface.name)
			}
		}
		full := p95(surface.samples, func(o observation) time.Duration { return o.full })
		t.Logf("%s p95: ACK to full result %v, ACK to probe start %v, request dispatch %v, request to first byte %v, response delivery %v, round trip %v", surface.name,
			p95(surface.samples, func(o observation) time.Duration { return o.lag }),
			p95(surface.samples, func(o observation) time.Duration { return o.probeWait }),
			p95(surface.samples, func(o observation) time.Duration { return o.dispatch }),
			p95(surface.samples, func(o observation) time.Duration { return o.firstByte }),
			p95(surface.samples, func(o observation) time.Duration { return o.delivery }), full)
		if latencyCheck && surface.target > 0 && full > surface.target {
			t.Errorf("%s p95 %v exceeds %v", surface.name, full, surface.target)
		}
	}
	if len(mixed) != 0 || bulkBackfill {
		checkpointCtx, cancel := context.WithDeadline(ctx, last.Add(12*time.Second))
		defer cancel()
		var status checkpointStatus
		want := uint64(seedRows + len(rows))
		if !bulkBackfill {
			want++ // The ordinary replay check also appends a final witness.
		}
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for status.Rows != want {
			body, err := request(checkpointCtx, http.MethodGet, "/checkpointz", nil, http.StatusOK)
			if err != nil {
				t.Fatalf("waiting for checkpoint at %d rows, last had %d: %v", want, status.Rows, err)
			}
			requireCheckpointOK(t, json.Unmarshal(body, &status))
			if status.Rows == want {
				break
			}
			select {
			case <-checkpointCtx.Done():
				t.Fatalf("waiting for checkpoint at %d rows, last had %d: %v", want, status.Rows, checkpointCtx.Err())
			case <-tick.C:
			}
		}
		t.Logf("checkpoint covered %d rows by %s after the final intake acknowledgment (%d segment bytes)",
			status.Rows, time.Since(last), status.StoredBytes)
		if child != nil {
			// Measure the directory after the frozen checkpoint deadline,
			// including any predecessor files that still occupy space.
			if bulkBackfill {
				wait := time.NewTimer(time.Until(last.Add(12 * time.Second)))
				defer wait.Stop()
				select {
				case <-wait.C:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			checkCheckpointProcessMemory(t, child)
			logBackfillDisk(t, ctx, dir)
		}
	}
}

func logBackfillDisk(t *testing.T, ctx context.Context, dir string) {
	t.Helper()
	allocated, err := exec.CommandContext(ctx, "du", "-s", "-B1", dir).Output()
	requireCheckpointOK(t, err)
	parts := bytes.Fields(allocated)
	if len(parts) < 2 {
		t.Fatalf("invalid disk usage %q", allocated)
	}
	size, err := strconv.ParseUint(string(parts[0]), 10, 64)
	requireCheckpointOK(t, err)
	t.Logf("allocated bytes %d", size)
}

// Each case holds an authenticated range GET while the same process commits
// and serves a new batch, then kills the process before checking recovery.
func TestArchiveBackfillVisibilityDuringHeldRange(t *testing.T) {
	const corpusRows = 16_384
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	hotStart := start.AddDate(0, 0, 3)
	setRemoteArchiveTestEnv(t)
	binary := os.Getenv("BOG_BACKFILL_BINARY")
	if binary == "" {
		binary = buildVolumeTestBinary(t)
	}
	for _, tc := range []struct {
		name   string
		events bool
		line   func(int) string
	}{
		{"kubernetes", false, backfillKubernetesLine},
		{"security", true, func(i int) string {
			row, _ := backfillVisibilityRow(2*i, true)
			return row.Line
		}},
		{"mixed", false, func(i int) string {
			row, _ := fullBackfillRow(start, i, true)
			return row.Line
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			dir := privateDataDir(t)
			objects := &searchObjectServer{archiveObjectServer: &archiveObjectServer{t: t, objects: make(map[string][]byte)}}
			server := httptest.NewServer(objects)
			t.Cleanup(server.Close)
			flags := []string{"-ocsf=true", "-archive-url", server.URL + "/logs/test"}
			client, process := startMetricsServer(t, binary, dir, flags...)
			cold := make([]store.Row, corpusRows)
			for i := range cold {
				cold[i] = store.Row{TS: start.Add(time.Duration(i) * time.Millisecond), Line: tc.line(i)}
			}
			for batch := range slices.Chunk(cold, 1000) {
				_, body := client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, batch)), http.StatusNoContent)
				if len(body) != 0 {
					t.Fatalf("seed ingest returned nonempty receipt %q", body)
				}
			}
			checkpoint := waitArchiveCheckpoint(t, ctx, client, corpusRows, 8*time.Second)
			_, receipt := client.expectResponseContext(t, ctx, http.MethodPost, remoteArchiveOffloadPath(hotStart), "", http.StatusOK)
			checkArchiveReceipt(t, receipt, history.ArchiveReceipt{NewRows: corpusRows, ArchivedRows: corpusRows})
			waitForArchiveReclaim(t, ctx, filepath.Join(dir, checkpoint.OldestArchiveID))
			t.Logf("offloaded %d rows from %d encoded segment bytes", corpusRows, checkpoint.StoredBytes)
			logBackfillDisk(t, ctx, dir)
			objects.takeTraffic()
			query := "/query?" + remoteArchiveBounds(start, start.Add(time.Millisecond))
			if tc.events {
				query = "/events?class_uid=3002&status_id=1&" + remoteArchiveBounds(start, start.Add(time.Millisecond))
			}
			hot := make([]store.Row, 32)
			for i := range hot {
				// Exercise special bytes at different word offsets on the
				// live queue and verify they survive the restart byte for byte.
				host := strings.Repeat("x", i%8) + [...]string{`edge"'`, `edge\]`, "edge\vnode", "雪edge"}[i/8]
				hot[i] = store.Row{TS: hotStart.Add(time.Duration(i) * time.Millisecond), Line: fmt.Sprintf(
					"Jan 2 00:00:00 %s sshd[42]: Accepted password for hot%d from 192.0.2.8 port 2222 ssh2", host, i)}
			}
			hotBounds := remoteArchiveBounds(hotStart, hotStart.Add(time.Second))
			checkHot := func(ctx context.Context, service serviceClient) {
				t.Helper()
				_, raw := service.expectResponseContext(t, ctx, http.MethodGet, "/query?"+hotBounds, "", http.StatusOK)
				requireRawEventRows(t, bytes.NewReader(raw), hot)
				_, events := service.expectResponseContext(t, ctx, http.MethodGet, "/events?class_uid=3002&status_id=1&"+hotBounds, "", http.StatusOK)
				requireEventRows(t, bytes.NewReader(events), hot...)
			}
			tailCtx, stopTail := context.WithCancel(ctx)
			defer stopTail()
			tailReq, err := http.NewRequestWithContext(tailCtx, http.MethodGet, client.base+"/tail", nil)
			requireCheckpointOK(t, err)
			ready := time.AfterFunc(time.Second, stopTail)
			defer ready.Stop()
			tailClient := &http.Client{Transport: client.http.Transport}
			tail, err := tailClient.Do(tailReq)
			requireCheckpointOK(t, err)
			defer func() {
				stopTail()
				requireCheckpointOK(t, tail.Body.Close())
			}()
			scan := newBackfillSSEScanner(tail.Body)
			if tail.StatusCode != http.StatusOK || !scan.Scan() || scan.Text() != "event: ready" || !ready.Stop() {
				t.Fatalf("tail ready: %s %q (%v)", tail.Status, scan.Bytes(), scan.Err())
			}
			held := &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
			objects.hold.Store(held)
			release := sync.OnceFunc(func() { close(held.release) })
			readCtx, stopRead := context.WithCancel(ctx)
			done := make(chan struct{})
			var body []byte
			var status int
			var readErr error
			go func() {
				defer close(done)
				body, status, readErr = requestBackfillArchiveRange(readCtx, client, query)
			}()
			defer func() {
				stopRead()
				release()
				<-done
			}()
			select {
			case <-held.started:
			case <-done:
				t.Fatalf("cold query completed without the held GET: %d %q (%v)", status, body, readErr)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			ackCtx, stopIngest := context.WithTimeout(ctx, time.Second)
			defer stopIngest()
			_, ack := client.expectResponseContext(t, ackCtx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, hot)), http.StatusNoContent)
			acked := time.Now()
			if len(ack) != 0 {
				t.Fatalf("live ingest returned nonempty receipt %q", ack)
			}
			deadline := acked.Add(time.Second)
			probeCtx, stopProbes := context.WithDeadline(ctx, deadline)
			defer stopProbes()
			checkHot(probeCtx, client)
			searchLag := time.Since(acked)
			tailDeadline := time.AfterFunc(time.Until(deadline), stopTail)
			defer tailDeadline.Stop()
			for i, want := range hot {
				if !scan.Scan() {
					t.Fatalf("tail stopped after %d/%d live rows: %v", i, len(hot), scan.Err())
				}
				wire, ok := bytes.CutPrefix(scan.Bytes(), []byte("data: "))
				var got store.Row
				if err := jsonv2.Unmarshal(wire, &got); !ok || err != nil || got != want {
					t.Fatalf("tail row %d = %q (%v), want %+v", i, scan.Bytes(), err, want)
				}
			}
			if !tailDeadline.Stop() || time.Now().After(deadline) {
				t.Fatal("live search and tail did not finish within one second of the receipt")
			}
			t.Logf("ACK to exact raw and OCSF %s, ACK to %d exact SSE rows %s", searchLag, len(hot), time.Since(acked))
			select {
			case <-done:
				t.Fatalf("cold query completed during the hold: %d %q (%v)", status, body, readErr)
			default:
			}
			if traffic := objects.takeTraffic(); traffic.requests != 1 || traffic.body != 0 {
				t.Fatalf("expected only the held request while checking hot rows, got %+v", traffic)
			}
			release()
			<-done
			if status != http.StatusOK || readErr != nil {
				t.Fatalf("cold query after release: %d %q (%v)", status, body, readErr)
			}
			if tc.events {
				requireEventRows(t, bytes.NewReader(body), cold[0])
			} else {
				requireRawEventRows(t, bytes.NewReader(body), cold[:1])
			}
			traffic := objects.takeTraffic()
			if traffic.ranges == 0 || traffic.ranged == 0 || traffic.body != traffic.ranged {
				t.Fatalf("expected only verified range bytes during cold read, got %+v", traffic)
			}
			t.Logf("cold GET returned %d bytes across %d ranges (largest %d)", traffic.ranged, traffic.ranges, traffic.largest)
			killArchiveChild(t, process)
			client, _ = startMetricsServer(t, binary, dir, flags...)
			checkHot(ctx, client)
			if traffic := objects.takeTraffic(); traffic.requests != 0 {
				t.Fatalf("restart and hot queries contacted cold storage: %+v", traffic)
			}
		})
	}
}

func backfillKubernetesLine(i int) string {
	hash := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
	field := [...]string{
		fmt.Sprintf(`{"us":%d}`, i%30001), `{"ok":true}`, fmt.Sprintf(`{"route":"/v2/%x"}`, hash),
		fmt.Sprintf(`{"retries":%d}`, i%7), `{"labels":["edge","prod"]}`,
	}[i%5]
	return fmt.Sprintf(`{"trace_id":"%x","pod":"api-%d","k%d":%s}`, hash, i%128, i%5, field)
}

func requestBackfillArchiveRange(ctx context.Context, client serviceClient, path string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+path, nil)
	if err != nil {
		return nil, 0, err
	}
	res, err := client.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	body, err := io.ReadAll(res.Body)
	return body, res.StatusCode, errors.Join(err, res.Body.Close())
}

type backfillTailFrame struct {
	ordinal, batch, row int
	at                  time.Time
}

type backfillTailTiming struct {
	count   int
	total   time.Duration
	longest time.Duration
	ordinal int
}

func (s *backfillTailTiming) record(elapsed time.Duration, ordinal int) bool {
	s.count++
	s.total += elapsed
	if s.count == 1 || elapsed > s.longest {
		s.longest, s.ordinal = elapsed, ordinal
		return true
	}
	return false
}

type backfillTailProbe struct {
	epoch               time.Time
	rows                []store.Row
	seedRows, batchRows int
	arrivals            []time.Time
	appendOrder         []int
	lastFrame           backfillTailFrame
	readWait            backfillTailTiming
	readGap             backfillTailTiming
	validation          backfillTailTiming
}

// Measure body reads independently of Scanner, which can serve many
// complete frames from a single read. A gap measures time outside Read.
type backfillTailReader struct {
	ctx      context.Context
	body     io.Reader
	probe    *backfillTailProbe
	lastRead time.Time
}

func (r *backfillTailReader) Read(dst []byte) (int, error) {
	ordinal := r.probe.seedRows + len(r.probe.appendOrder)
	if len(r.probe.appendOrder) == len(r.probe.rows) {
		// Keep watching for unexpected frames until shutdown, but exclude
		// the idle read after all expected workload rows have arrived.
		return r.body.Read(dst)
	}
	start := time.Now()
	if !r.lastRead.IsZero() {
		gap := start.Sub(r.lastRead)
		if r.probe.readGap.record(gap, ordinal) && gap >= 10*time.Millisecond && trace.IsEnabled() {
			trace.Logf(r.ctx, "backfill.client-tail-read-gap", "next-ordinal=%d duration-ns=%d", ordinal, gap.Nanoseconds())
		}
	}
	n, err := r.body.Read(dst)
	r.lastRead = time.Now()
	wait := r.lastRead.Sub(start)
	if r.probe.readWait.record(wait, ordinal) && wait >= 10*time.Millisecond && trace.IsEnabled() {
		trace.Logf(r.ctx, "backfill.client-tail-read-wait", "next-ordinal=%d bytes=%d duration-ns=%d error=%v",
			ordinal, n, wait.Nanoseconds(), err)
	}
	return n, err
}

func newBackfillSSEScanner(r io.Reader) *bufio.Scanner {
	scan := bufio.NewScanner(r)
	scan.Buffer(make([]byte, 32<<10), 6*store.MaxBatch+256)
	scan.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		// The standalone stream emits one field per frame. Keep its data
		// line in the scanner until the entire blank separator arrives.
		if end := bytes.IndexByte(data, '\n'); end >= 0 {
			blank := end + 1
			if blank < len(data) && data[blank] == '\r' {
				blank++
			}
			if blank < len(data) {
				if data[blank] != '\n' {
					return 0, nil, errBackfillSSESeparator
				}
				return blank + 1, bytes.TrimSuffix(data[:end], []byte("\r")), nil
			}
		}
		if atEOF && len(data) != 0 {
			return 0, nil, io.ErrUnexpectedEOF
		}
		return 0, nil, nil
	})
	return scan
}

var errBackfillSSESeparator = errors.New("missing SSE frame separator")

func (p *backfillTailProbe) read(ctx context.Context, scan *bufio.Scanner, witness *store.Row, pause time.Duration, complete chan<- struct{}) (string, error) {
	previous := -1
	for scan.Scan() {
		frameAt := time.Now()
		received := len(p.appendOrder)
		ordinal := p.seedRows + received
		p.lastFrame = backfillTailFrame{ordinal: ordinal, batch: -1, row: -1, at: frameAt}
		// Scanner lends one complete frame. Decode before advancing it.
		data, ok := bytes.CutPrefix(scan.Bytes(), []byte("data: "))
		if !ok {
			return "invalid-frame", fmt.Errorf("unexpected SSE frame at ordinal %d: %q", ordinal, scan.Bytes())
		}
		var row store.Row
		if err := jsonv2.Unmarshal(data, &row); err != nil {
			return "invalid-frame", fmt.Errorf("invalid SSE row at ordinal %d: %w", ordinal, err)
		}
		if received == len(p.rows) && witness != nil && row == *witness {
			return "witness", nil
		}
		base := p.epoch
		if row.TS.Before(base) {
			base = base.Add(-24 * time.Hour)
		}
		i := int(row.TS.Sub(base)/time.Microsecond) - p.seedRows
		if i < 0 || i >= len(p.rows) || !row.TS.Equal(p.rows[i].TS) {
			return "unexpected-row", fmt.Errorf("unexpected tail row at ordinal %d: %+v", ordinal, row)
		}
		p.lastFrame.batch, p.lastFrame.row = i/p.batchRows, i%p.batchRows
		if row.Line != p.rows[i].Line || !p.arrivals[i].IsZero() {
			return "unexpected-row", fmt.Errorf("unexpected or duplicate tail row at ordinal %d: %+v", ordinal, row)
		}
		offset := received % p.batchRows
		if i%p.batchRows != offset || offset != 0 && i != previous+1 {
			return "out-of-order", fmt.Errorf("tail interleaved append batches at ordinal %d: row %d followed %d", ordinal, i, previous)
		}
		// Sample validation without moving the frame timestamp or adding
		// another clock read to every frame on the throughput path.
		if received%64 == 0 {
			elapsed := time.Since(frameAt)
			if p.validation.record(elapsed, ordinal) && elapsed >= 10*time.Millisecond && trace.IsEnabled() {
				trace.Logf(ctx, "backfill.client-tail-validate", "ordinal=%d duration-ns=%d", ordinal, elapsed.Nanoseconds())
			}
		}
		previous = i
		p.arrivals[i] = frameAt
		p.appendOrder = append(p.appendOrder, i)
		if trace.IsEnabled() && (offset == 0 || offset == p.batchRows-1) {
			trace.Logf(ctx, "backfill.client-tail", "batch=%d row=%d ordinal=%d last=%t age-ns=%d",
				p.lastFrame.batch, offset, ordinal, offset == p.batchRows-1, time.Since(frameAt).Nanoseconds())
		}
		if received == 0 && pause != 0 {
			trace.Logf(ctx, "backfill.client-tail-pause", "duration-ns=%d", pause.Nanoseconds())
			timer := time.NewTimer(pause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "canceled", ctx.Err()
			case <-timer.C:
			}
		}
		if len(p.appendOrder) == len(p.rows) {
			close(complete)
		}
	}
	received := len(p.appendOrder)
	err := scan.Err()
	switch {
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		if witness == nil && received == len(p.rows) {
			return "drained", nil
		}
		return "canceled", fmt.Errorf("tail stopped after %d of %d rows: %w", received, len(p.rows), err)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "incomplete-frame", fmt.Errorf("incomplete SSE frame at ordinal %d: %w", p.seedRows+received, err)
	case errors.Is(err, errBackfillSSESeparator):
		return "invalid-frame", fmt.Errorf("invalid SSE frame at ordinal %d: %w", p.seedRows+received, err)
	case err != nil:
		return "read-error", fmt.Errorf("tail stopped after %d of %d rows: %w", received, len(p.rows), err)
	default:
		return "eof", fmt.Errorf("tail ended after %d of %d rows: %w", received, len(p.rows), io.EOF)
	}
}

type backfillTailScore struct {
	timely, late, missing, withoutAck int
	firstLate, firstWaveLate          int // Offsets in appendOrder.
	worstLag                          time.Duration
}

func (p *backfillTailProbe) score(acks []time.Time, writers int) backfillTailScore {
	score := backfillTailScore{missing: len(p.rows) - len(p.appendOrder), firstLate: -1, firstWaveLate: -1}
	for offset, i := range p.appendOrder {
		ack := acks[i/p.batchRows]
		if ack.IsZero() {
			score.withoutAck++
			continue
		}
		lag := max(0, p.arrivals[i].Sub(ack))
		score.worstLag = max(score.worstLag, lag)
		if lag <= time.Second {
			score.timely++
			continue
		}
		score.late++
		if score.firstLate < 0 {
			score.firstLate = offset
		}
		if i < writers*p.batchRows && score.firstWaveLate < 0 {
			score.firstWaveLate = offset
		}
	}
	return score
}

// The validated prefix preserves whole batches in append order. Within a
// partially received batch, its last verified row identifies the next row.
// At a batch boundary, concurrent writers can publish in any order.
func (p *backfillTailProbe) firstMissing() (ordinal, batch, row int) {
	received := len(p.appendOrder)
	ordinal = p.seedRows + received
	row = received % p.batchRows
	if row == 0 {
		return ordinal, -1, row
	}
	return ordinal, p.appendOrder[received-1] / p.batchRows, row
}

func (p *backfillTailProbe) report(t *testing.T, ctx context.Context, started time.Time, acks []time.Time, writers int, reason string, err error) {
	t.Helper()
	frame := p.lastFrame
	if frame.at.IsZero() {
		t.Logf("tail stopped: reason=%s; no complete data frame; error=%v", reason, err)
	} else {
		t.Logf("tail stopped: reason=%s; last complete SSE frame: ordinal=%d batch=%d row=%d elapsed-from-barrier=%s; error=%v",
			reason, frame.ordinal, frame.batch, frame.row, frame.at.Sub(started), err)
	}
	if err != nil {
		t.Error(err)
	}
	for _, timing := range []struct {
		name  string
		stats backfillTailTiming
	}{
		{"body read wait", p.readWait}, {"body read gap", p.readGap}, {"sampled frame validation", p.validation},
	} {
		if s := timing.stats; s.count != 0 {
			t.Logf("tail %s: %d observations, total %s, maximum %s at ordinal %d",
				timing.name, s.count, s.total, s.longest, s.ordinal)
		}
	}
	score := p.score(acks, writers)
	if offset := score.firstLate; offset >= 0 {
		i := p.appendOrder[offset]
		batch := i / p.batchRows
		lag := p.arrivals[i].Sub(acks[batch])
		t.Logf("first late tail row: append ordinal %d, batch %d row %d, complete 204 at +%s, complete frame at +%s, lag %s",
			p.seedRows+offset, batch, i%p.batchRows, acks[batch].Sub(started), p.arrivals[i].Sub(started), lag)
		trace.Logf(ctx, "backfill.first-late-tail", "ordinal=%d batch=%d row=%d lag_ns=%d", p.seedRows+offset, batch, i%p.batchRows, lag.Nanoseconds())
	}
	if offset := score.firstWaveLate; offset >= 0 {
		i := p.appendOrder[offset]
		t.Errorf("first-wave tail row %d arrived %s after acknowledgment", i, p.arrivals[i].Sub(acks[i/p.batchRows]))
	}
	if score.missing != 0 {
		ordinal, batch, row := p.firstMissing()
		if batch >= 0 {
			t.Logf("first missing tail row: append ordinal %d, batch %d row %d", ordinal, batch, row)
			trace.Logf(ctx, "backfill.first-missing-tail", "ordinal=%d batch=%d row=%d", ordinal, batch, row)
		} else {
			t.Logf("first missing tail row: append ordinal %d", ordinal)
			trace.Logf(ctx, "backfill.first-missing-tail", "ordinal=%d", ordinal)
		}
		t.Errorf("tail delivered %d of %d exact rows", len(p.appendOrder), len(p.rows))
	}
	t.Logf("tail delivered %d of %d rows within one second of acknowledgment; %d late, %d missing, %d received without a complete 204; maximum observed lag %s",
		score.timely, len(p.rows), score.late, score.missing, score.withoutAck, score.worstLag)
	if (score.late+score.missing)*100 > len(p.rows) {
		t.Errorf("%d late and %d missing of %d tail rows exceed the one-second visibility allowance", score.late, score.missing, len(p.rows))
	}
}

func TestBackfillTailFirstMissing(t *testing.T) {
	for _, tc := range []struct {
		name                string
		prefix              []int
		ordinal, batch, row int
	}{
		{name: "before first batch", ordinal: 10, batch: -1},
		{name: "after a complete batch", prefix: []int{6, 7, 8}, ordinal: 13, batch: -1},
		{name: "within a reordered batch", prefix: []int{6, 7, 8, 3, 4}, ordinal: 15, batch: 1, row: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := backfillTailProbe{
				seedRows: 10, batchRows: 3, appendOrder: tc.prefix,
				lastFrame: backfillTailFrame{batch: 4}, // May be an invalid, unverified frame.
			}
			if ordinal, batch, row := probe.firstMissing(); ordinal != tc.ordinal || batch != tc.batch || row != tc.row {
				t.Fatalf("first missing = (%d, %d, %d), want (%d, %d, %d)", ordinal, batch, row, tc.ordinal, tc.batch, tc.row)
			}
		})
	}
}

func TestBackfillTailReadTiming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body, writer := io.Pipe()
		written := make(chan error, 1)
		go func() {
			time.Sleep(2 * time.Millisecond)
			_, err := io.WriteString(writer, "x")
			written <- errors.Join(err, writer.Close())
		}()

		probe := backfillTailProbe{seedRows: 10, rows: make([]store.Row, 2)}
		reader := backfillTailReader{ctx: t.Context(), body: body, probe: &probe}
		var dst [1]byte
		n, err := reader.Read(dst[:])
		if n != 1 || dst[0] != 'x' || err != nil {
			t.Errorf("first read = %d, %q, %v", n, dst, err)
		}
		probe.appendOrder = append(probe.appendOrder, 0)
		time.Sleep(8 * time.Millisecond)
		if n, err := reader.Read(dst[:]); n != 0 || !errors.Is(err, io.EOF) {
			t.Errorf("terminal read = %d, %v", n, err)
		}
		requireCheckpointOK(t, errors.Join(body.Close(), <-written))
		wantWait := backfillTailTiming{count: 2, total: 2 * time.Millisecond, longest: 2 * time.Millisecond, ordinal: 10}
		wantGap := backfillTailTiming{count: 1, total: 8 * time.Millisecond, longest: 8 * time.Millisecond, ordinal: 11}
		if probe.readWait != wantWait || probe.readGap != wantGap {
			t.Errorf("read wait = %+v, want %+v; read gap = %+v, want %+v", probe.readWait, wantWait, probe.readGap, wantGap)
		}
	})
}

// Simulate a client whose receive window contracts after the writer has
// warmed up. It still reads regularly, but a single large write can take
// longer than the replay socket's progress deadline.
func TestBackfillTailKeepsMakingProgressAfterFastWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const frameBytes, fastRows, totalRows = 1024, 512, 1024
		rows := make([]store.Row, totalRows)
		source := &backfillTailWireSource{records: make([][]byte, totalRows)}
		for i := range rows {
			stamp := eventEpoch.Add(time.Duration(i) * time.Microsecond)
			prefix := fmt.Sprintf(`{"ts":%q,"line":"`, stamp.Format(time.RFC3339Nano))
			suffix := fmt.Sprintf(" row=%04d", i)
			line := strings.Repeat("x", frameBytes-len("data: \n\n")-len(prefix)-len(suffix)-len(`"}`)) + suffix
			rows[i] = store.Row{TS: stamp, Line: line}
			source.records[i] = []byte(prefix + line + `"}`)
		}

		server, peer := net.Pipe()
		defer peer.Close()
		handler := httpapi.NewReplayLiveHandler(t.Context(), func() (httpapi.LiveSubscription, error) {
			return source, nil
		})
		go func() {
			defer server.Close()
			defer func() {
				if failure := recover(); failure != nil && failure != http.ErrAbortHandler {
					panic(failure)
				}
			}()
			handler.ServeHTTP(&backfillTailPipeWriter{Conn: server, header: make(http.Header)},
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tail", nil))
		}()

		// Read the initial fast prefix without delay. Then accept up to
		// 8 KiB every 1.1 s. Progress continues even if a 32 KiB write
		// would hit the four-second deadline before returning.
		const ready = "event: ready\n\n"
		read := io.MultiReader(io.LimitReader(peer, int64(len(ready)+fastRows*frameBytes)),
			backfillSlowReader{reader: peer})
		scan := newBackfillSSEScanner(read)
		if !scan.Scan() || scan.Text() != "event: ready" {
			t.Fatalf("tail ready: %q (%v)", scan.Text(), scan.Err())
		}
		probe := backfillTailProbe{
			epoch: eventEpoch, rows: rows[:totalRows-1], batchRows: 1,
			arrivals: make([]time.Time, totalRows-1),
		}
		stop, err := probe.read(t.Context(), scan, &rows[totalRows-1], 0, make(chan struct{}))
		if err != nil || stop != "witness" {
			t.Fatalf("tail stopped at ordinal %d (%s): %v", probe.lastFrame.ordinal, stop, err)
		}
		t.Logf("received all %d exact frames after the socket slowed", totalRows)
	})
}

func TestBackfillTailReusesDeadlineDuringFastWrites(t *testing.T) {
	for _, tc := range []struct {
		name            string
		writeDelay      time.Duration
		deadlineUpdates int
	}{
		{name: "fast chunks", deadlineUpdates: 2},
		{name: "chunks outlast the renewal window", writeDelay: 10 * time.Millisecond, deadlineUpdates: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const frameBytes = 1024
				record := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"` +
					strings.Repeat("x", frameBytes-len(`data: {"ts":"2026-01-02T00:00:00Z","line":""}`)-2) + `"}`)
				source := &backfillTailWireSource{records: make([][]byte, 64)}
				for i := range source.records {
					source.records[i] = record
				}
				handler := httpapi.NewReplayLiveHandler(t.Context(), func() (httpapi.LiveSubscription, error) {
					return source, nil
				})
				writer := &backfillTailDeadlineWriter{
					ResponseRecorder: httptest.NewRecorder(), writeDelay: tc.writeDelay,
				}
				handler.ServeHTTP(writer, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tail", nil))
				if writer.updates != tc.deadlineUpdates || writer.chunks != 4 || !writer.deadline.IsZero() {
					t.Fatalf("wrote %d chunks, armed %d deadlines, remaining %v", writer.chunks, writer.updates, writer.deadline)
				}
				if got := writer.Body.String(); got != "event: ready\n\n"+strings.Repeat("data: "+string(record)+"\n\n", 64) {
					t.Fatalf("tail produced %d bytes without the expected frames", len(got))
				}
			})
		})
	}
}

type backfillTailDeadlineWriter struct {
	*httptest.ResponseRecorder
	writeDelay      time.Duration
	deadline        time.Time
	updates, chunks int
}

func (w *backfillTailDeadlineWriter) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	if !deadline.IsZero() {
		w.updates++
	}
	return nil
}

func (w *backfillTailDeadlineWriter) Write(data []byte) (int, error) {
	w.chunks++
	time.Sleep(w.writeDelay)
	if w.deadline.IsZero() || !time.Now().Before(w.deadline) {
		return 0, os.ErrDeadlineExceeded
	}
	return w.ResponseRecorder.Write(data)
}

type backfillSlowReader struct{ reader io.Reader }

func (r backfillSlowReader) Read(p []byte) (int, error) {
	time.Sleep(1100 * time.Millisecond)
	return r.reader.Read(p[:min(len(p), 8<<10)])
}

type backfillTailPipeWriter struct {
	net.Conn
	header http.Header
}

func (w *backfillTailPipeWriter) Header() http.Header { return w.header }
func (*backfillTailPipeWriter) WriteHeader(int)       {}
func (*backfillTailPipeWriter) Flush()                {}

type backfillTailWireSource struct{ records [][]byte }

func (*backfillTailWireSource) NextBatch(context.Context, []store.Row) (int, error) {
	panic("expected the replay visitor")
}

func (*backfillTailWireSource) Close() {}

func (s *backfillTailWireSource) VisitLiveBatch(_ context.Context, limit int, visit httpapi.LiveBatchVisitor) (int, error) {
	n := min(limit, len(s.records))
	for i, record := range s.records[:n] {
		ok, err := visit(store.Row{}, record)
		if !ok || err != nil {
			s.records = s.records[i:]
			return i, err
		}
	}
	s.records = s.records[n:]
	if len(s.records) == 0 {
		return n, io.EOF
	}
	return n, nil
}

func TestBackfillTailProbeFrames(t *testing.T) {
	const seedRows, batchRows = 4, 2
	epoch := eventEpoch
	rows := make([]store.Row, 4)
	for i := range rows {
		rows[i] = store.Row{TS: epoch.Add(time.Duration(seedRows+i) * time.Microsecond), Line: fmt.Sprintf("line %d\n<original>", i)}
	}
	frame := func(row store.Row) string {
		t.Helper()
		data, err := json.Marshal(row)
		requireCheckpointOK(t, err)
		return "data: " + string(data) + "\n\n"
	}
	first, second := frame(rows[2]), frame(rows[3])
	altered := rows[2]
	altered.Line = "changed"
	for _, tc := range []struct {
		name, stream, reason string
		err                  error
		order                []int
		ordinal, batch, row  int
	}{
		{name: "EOF before any data", reason: "eof", err: io.EOF, ordinal: -1, batch: -1, row: -1},
		{name: "EOF on a frame boundary", stream: first, reason: "eof", err: io.EOF, order: []int{2}, ordinal: 4, batch: 1, row: 0},
		{name: "EOF in a data line", stream: first + strings.TrimRight(second, "\n"), reason: "incomplete-frame", err: io.ErrUnexpectedEOF, order: []int{2}, ordinal: 4, batch: 1, row: 0},
		{name: "EOF before separator", stream: first + strings.TrimSuffix(second, "\n"), reason: "incomplete-frame", err: io.ErrUnexpectedEOF, order: []int{2}, ordinal: 4, batch: 1, row: 0},
		{name: "EOF within CRLF separator", stream: first + strings.TrimSuffix(second, "\n") + "\r", reason: "incomplete-frame", err: io.ErrUnexpectedEOF, order: []int{2}, ordinal: 4, batch: 1, row: 0},
		{name: "fragmented CRLF frames", stream: strings.ReplaceAll(first+second, "\n", "\r\n"), reason: "eof", err: io.EOF, order: []int{2, 3}, ordinal: 5, batch: 1, row: 1},
		{name: "missing separator", stream: strings.TrimSuffix(first, "\n") + second, reason: "invalid-frame", err: errBackfillSSESeparator, ordinal: -1, batch: -1, row: -1},
		{name: "last frame has invalid JSON", stream: first + "data: {\n\n", reason: "invalid-frame", order: []int{2}, ordinal: 5, batch: -1, row: -1},
		{name: "altered row", stream: frame(altered), reason: "unexpected-row", ordinal: 4, batch: 1, row: 0},
		{name: "duplicate row", stream: first + second + first, reason: "unexpected-row", order: []int{2, 3}, ordinal: 6, batch: 1, row: 0},
		{name: "interleaved batches", stream: first + frame(rows[1]), reason: "out-of-order", order: []int{2}, ordinal: 5, batch: 0, row: 1},
		{name: "all rows then EOF", stream: first + second + frame(rows[0]) + frame(rows[1]), reason: "eof", err: io.EOF, order: []int{2, 3, 0, 1}, ordinal: 7, batch: 0, row: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := backfillTailProbe{
				epoch: epoch, rows: rows, seedRows: seedRows, batchRows: batchRows, arrivals: make([]time.Time, len(rows)),
				lastFrame: backfillTailFrame{ordinal: -1, batch: -1, row: -1},
			}
			started := time.Now()
			complete := make(chan struct{})
			input := iotest.OneByteReader(strings.NewReader(tc.stream))
			reason, err := p.read(t.Context(), newBackfillSSEScanner(input), nil, 0, complete)
			if reason != tc.reason || err == nil || tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("stop = %s, %v; want %s, %v", reason, err, tc.reason, tc.err)
			}
			if !slices.Equal(p.appendOrder, tc.order) {
				t.Errorf("append order = %v, want %v", p.appendOrder, tc.order)
			}
			frame := p.lastFrame
			if frame.ordinal != tc.ordinal || frame.batch != tc.batch || frame.row != tc.row {
				t.Errorf("last complete frame = %+v, want ordinal %d batch %d row %d", frame, tc.ordinal, tc.batch, tc.row)
			}
			if tc.ordinal < 0 && !frame.at.IsZero() || tc.ordinal >= 0 && frame.at.Before(started) {
				t.Errorf("unexpected frame completion time %v", frame.at)
			}
			select {
			case <-complete:
				if len(tc.order) != len(rows) {
					t.Error("signaled completeness for a partial stream")
				}
			default:
				if len(tc.order) == len(rows) {
					t.Error("did not signal completeness after all expected rows")
				}
			}
		})
	}
}

func TestBackfillTailProbeScore(t *testing.T) {
	ack := eventEpoch
	for _, tc := range []struct {
		name     string
		acks     []time.Time
		arrivals []time.Time
		order    []int
		want     backfillTailScore
	}{
		{
			name: "timely late and missing in append order",
			acks: []time.Time{ack, ack}, arrivals: []time.Time{ack.Add(-time.Millisecond), {}, ack.Add(time.Second), ack.Add(time.Second + time.Nanosecond)},
			order: []int{2, 3, 0},
			want:  backfillTailScore{timely: 2, late: 1, missing: 1, firstLate: 1, firstWaveLate: -1, worstLag: time.Second + time.Nanosecond},
		},
		{
			name: "partial intake has an unacknowledged row and a late first-wave row",
			acks: []time.Time{ack, {}}, arrivals: []time.Time{ack.Add(2 * time.Second), {}, ack, {}},
			order: []int{2, 0},
			want:  backfillTailScore{late: 1, missing: 2, withoutAck: 1, firstLate: 1, firstWaveLate: 1, worstLag: 2 * time.Second},
		},
		{
			name: "EOF before any row",
			acks: []time.Time{ack, ack}, arrivals: make([]time.Time, 4),
			want: backfillTailScore{missing: 4, firstLate: -1, firstWaveLate: -1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := backfillTailProbe{batchRows: 2, rows: make([]store.Row, len(tc.arrivals)), arrivals: tc.arrivals, appendOrder: tc.order}
			if got := p.score(tc.acks, 1); got != tc.want {
				t.Errorf("score = %+v, want %+v", got, tc.want)
			}
		})
	}
}

type terminalBackfillReplay struct {
	record []byte
	err    error
}

func (s *terminalBackfillReplay) NextBatch(context.Context, []store.Row) (int, error) {
	return 0, errors.New("expected the replay visitor")
}

func (s *terminalBackfillReplay) Close() {}

func (s *terminalBackfillReplay) VisitLiveBatch(_ context.Context, _ int, visit httpapi.LiveBatchVisitor) (int, error) {
	ok, err := visit(store.Row{}, s.record)
	clear(s.record)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, errors.New("delivery rejected its first row")
	}
	return 1, s.err
}

func TestBackfillTailFlushesVerifiedPrefixBeforeTerminalReplay(t *testing.T) {
	const record = `{"ts":"2026-01-02T00:00:00Z","line":"verified prefix"}`
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{name: "complete prefix then EOF", err: io.EOF},
		{name: "complete prefix then replay failure", err: errors.New("replay failed"), want: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &terminalBackfillReplay{record: []byte(record), err: tc.err}
			server := httptest.NewServer(httpapi.NewReplayLiveHandler(t.Context(), func() (httpapi.LiveSubscription, error) {
				return source, nil
			}))
			defer server.Close()
			client := server.Client()
			client.Timeout = 5 * time.Second
			res, err := client.Get(server.URL)
			requireCheckpointOK(t, err)
			data, err := io.ReadAll(res.Body)
			requireCheckpointOK(t, res.Body.Close())
			if res.StatusCode != http.StatusOK || string(data) != "event: ready\n\ndata: "+record+"\n\n" || !errors.Is(err, tc.want) {
				t.Fatalf("tail: %s %q (%v), want ready, verified prefix and %v", res.Status, data, err, tc.want)
			}
		})
	}
}

// Match the common spaced NDJSON form while preserving microsecond times.
func encodeBackfillBatch(rows []store.Row) []byte {
	payload := make([]byte, 0, len(rows)*128)
	for _, row := range rows {
		payload = append(payload, `{"ts": "`...)
		payload = row.TS.AppendFormat(payload, "2006-01-02T15:04:05.000000Z")
		payload = append(payload, `", "line": `...)
		payload = strconv.AppendQuote(payload, row.Line)
		payload = append(payload, '}', '\n')
	}
	return payload
}

func fullBackfillRow(epoch time.Time, i int, live bool) (store.Row, string) {
	stamp := epoch.Add(time.Duration(i) * time.Microsecond)
	if !live {
		stamp = stamp.Add(-24 * time.Hour)
	}
	hash := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
	user := fmt.Sprintf("u%x", hash[:6])
	ip := fmt.Sprintf("%d.%d.%d.%d", hash[0], hash[1], hash[2], hash[3])
	writer := i / 1000 % 32
	var line string
	switch i % 4 {
	case 0:
		line = fmt.Sprintf("%s svc%d sshd[%d]: Accepted password for %s from %s port 2222 ssh2",
			stamp.Format("Jan 02 15:04:05"), writer, 1000+writer, user, ip)
	case 1:
		line = fmt.Sprintf("%s - - [%s] \"GET /api/v%d/orders/%x HTTP/1.1\" %d %d",
			ip, stamp.Format("02/Jan/2006:15:04:05 +0000"), i%7, hash[:8], 200+i%5, 100+i%32768)
	case 2:
		line = fmt.Sprintf("svc%d RX queue=%d peer=%s dropped=%d", writer, i%64, ip, i%513)
	case 3:
		line = fmt.Sprintf("service=svc%d op=%s duration_us=%d request_id=%x",
			writer, [...]string{"read", "write", "flush"}[i%3], i%7139, hash[:12])
	}
	return store.Row{TS: stamp, Line: line}, user
}

func backfillVisibilityRow(i int, live bool) (store.Row, string) {
	stamp := eventEpoch.Add(time.Duration(i) * time.Microsecond)
	if !live {
		stamp = stamp.Add(-24 * time.Hour)
	}
	hash := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
	user := fmt.Sprintf("u%x", hash[:6])
	var line string
	if i%2 == 0 {
		line = fmt.Sprintf("%s svc%d sshd[%d]: Accepted password for %s from %d.%d.%d.%d port 2222 ssh2",
			stamp.Format("Jan 02 15:04:05"), i%32, 1000+i%32768, user, hash[0], hash[1], hash[2], hash[3])
	} else {
		line = fmt.Sprintf("service=svc%d op=%s duration_us=%d request_id=%x", i%32,
			[...]string{"read", "write", "flush"}[i%3], i%7139, hash[:12])
	}
	return store.Row{TS: stamp, Line: line}, user
}
