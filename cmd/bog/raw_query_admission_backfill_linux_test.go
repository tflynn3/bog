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
	"time"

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
	if os.Getenv("BOG_BACKFILL_TRACE") == "1" {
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
		client, child = startMetricsServer(t, binary, dir, "-ocsf=true")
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

	request := func(ctx context.Context, method, path string, data []byte, status int) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, method, client.base+path, bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		res, err := client.http.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(res.Body)
		if err := errors.Join(err, res.Body.Close()); err != nil {
			return nil, err
		}
		if res.StatusCode != status || status == http.StatusNoContent && len(body) != 0 {
			return nil, fmt.Errorf("%s: %s %q", path, res.Status, body)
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
	scan := bufio.NewScanner(res.Body)
	scan.Buffer(make([]byte, 32<<10), 6*store.MaxBatch+256)
	if res.StatusCode != http.StatusOK || !scan.Scan() || scan.Text() != "event: ready" || !scan.Scan() || len(scan.Bytes()) != 0 || !readyTimeout.Stop() {
		t.Fatalf("tail did not become ready: %s %q, scan: %v; close: %v", res.Status, scan.Text(), scan.Err(), res.Body.Close())
	}
	arrivals := make([]time.Time, len(rows))
	appendOrder := make([]int, 0, len(rows))
	tailComplete, tailDone := make(chan struct{}), make(chan struct{})
	var tailErr error
	witness := store.Row{TS: epoch, Line: "after full backfill tail delivery"}
	go func() {
		defer close(tailDone)
		tailErr = func() (err error) {
			received, previous := 0, -1
			var lastFrame time.Time
			reason := "error"
			defer func() {
				if trace.IsEnabled() {
					if reason == "error" {
						switch {
						case tailCtx.Err() != nil:
							reason = "canceled"
						case errors.Is(scan.Err(), io.ErrUnexpectedEOF), errors.Is(err, io.ErrUnexpectedEOF):
							reason = "eof"
						}
					}
					age := time.Duration(0)
					if !lastFrame.IsZero() {
						age = time.Since(lastFrame)
					}
					batch, row := -1, -1
					if previous >= 0 {
						batch, row = previous/batchRows, previous%batchRows
					}
					trace.Logf(ctx, "backfill.client-tail-stop",
						"reason=%s received=%d ordinal=%d batch=%d row=%d frame-age-ns=%d error=%v",
						reason, received, seedRows+received-1, batch, row, age.Nanoseconds(), err)
				}
			}()
			defer func() { err = errors.Join(err, res.Body.Close()) }()
			for scan.Scan() {
				data, ok := bytes.CutPrefix(scan.Bytes(), []byte("data: "))
				if !ok {
					return fmt.Errorf("unexpected SSE frame %q", scan.Bytes())
				}
				var row store.Row
				if err := json.Unmarshal(data, &row); err != nil {
					return err
				}
				if !scan.Scan() {
					readErr := scan.Err()
					if readErr == nil {
						readErr = io.ErrUnexpectedEOF
					}
					return fmt.Errorf("incomplete SSE frame at ordinal %d: %w", seedRows+received, readErr)
				}
				if len(scan.Bytes()) != 0 {
					return fmt.Errorf("missing SSE separator at ordinal %d", seedRows+received)
				}
				frameAt := time.Now()
				if received == len(rows) && row == witness {
					reason = "witness"
					return nil
				}
				base := epoch
				if row.TS.Before(epoch) {
					base = base.Add(-24 * time.Hour)
				}
				i := int(row.TS.Sub(base)/time.Microsecond) - seedRows
				if i < 0 || i >= len(rows) || !row.TS.Equal(rows[i].TS) || row.Line != rows[i].Line || !arrivals[i].IsZero() {
					return fmt.Errorf("unexpected or duplicate tail row %+v", row)
				}
				offset := received % batchRows
				if i%batchRows != offset || offset != 0 && i != previous+1 {
					return fmt.Errorf("tail interleaved append batches at ordinal %d: row %d followed %d", seedRows+received, i, previous)
				}
				previous = i
				lastFrame = frameAt
				arrivals[i] = lastFrame
				appendOrder = append(appendOrder, i)
				if trace.IsEnabled() && (i%batchRows == 0 || i%batchRows == batchRows-1) {
					trace.Logf(ctx, "backfill.client-tail", "batch=%d row=%d ordinal=%d last=%t age-ns=%d",
						i/batchRows, i%batchRows, seedRows+received, i%batchRows == batchRows-1, time.Since(frameAt).Nanoseconds())
				}
				received++
				if received == 1 && readerPause != 0 {
					trace.Logf(ctx, "backfill.client-tail-pause", "duration-ns=%d", readerPause.Nanoseconds())
					timer := time.NewTimer(readerPause)
					select {
					case <-tailCtx.Done():
						timer.Stop()
						reason = "canceled"
						return tailCtx.Err()
					case <-timer.C:
					}
				}
				if received == len(rows) {
					close(tailComplete)
				}
			}
			switch {
			case tailCtx.Err() != nil:
				reason = "canceled"
			case scan.Err() == nil || errors.Is(scan.Err(), io.ErrUnexpectedEOF):
				reason = "eof"
			}
			if bulkBackfill && received == len(rows) && tailCtx.Err() != nil {
				return nil
			}
			if err := scan.Err(); err != nil {
				return fmt.Errorf("tail ended after %d of %d rows: %w", received, len(rows), err)
			}
			return fmt.Errorf("tail ended after %d of %d rows without its final witness", received, len(rows))
		}()
	}()
	defer func() {
		stopTail()
		<-tailDone
		if tailErr != nil && !t.Failed() {
			t.Error(tailErr)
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
	acks := make([]time.Time, len(payloads))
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
						body, err := request(traced, http.MethodGet, route+"?"+params.Encode(), nil, http.StatusOK)
						now := time.Now()
						task.End()
						if err != nil {
							t.Errorf("batch %d %s: %v", b, route, err)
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
						if now.Sub(acks[b]) > time.Second {
							t.Errorf("batch %d %s took %s from ACK to full result", b, route, now.Sub(acks[b]))
						}
						if trace.IsEnabled() {
							trace.Logf(ctx, "backfill.client-search", "batch=%d route=%s row=%d lag-ns=%d",
								b, route, index, now.Sub(acks[b]).Nanoseconds())
						}
						sampleMu.Lock()
						dispatch, firstByte := time.Duration(wrote.Load()), time.Duration(first.Load())
						full := now.Sub(start)
						*samples = append(*samples, observation{
							probeWait: start.Sub(acks[b]), dispatch: dispatch, firstByte: max(0, firstByte-dispatch),
							delivery: max(0, full-firstByte), full: full, lag: now.Sub(acks[b]), completed: now,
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
	started := time.Now()
	close(begin)
	intake.Wait()
	last := time.Time{}
	for _, at := range acks {
		if at.After(last) {
			last = at
		}
	}
	close(probes)
	readers.Wait()
	var accepted int
	for _, ack := range acks {
		if !ack.IsZero() {
			accepted++
		}
	}
	t.Logf("%d/%d batches acknowledged, expected durable ordinal %d, in %s (%.0f rows/s)",
		accepted, len(payloads), seedRows+accepted*batchRows, last.Sub(started), float64(accepted*batchRows)/last.Sub(started).Seconds())
	if accepted != len(payloads) {
		return
	}
	if bulkBackfill && last.Sub(started) > 12*time.Second {
		t.Fatalf("full intake took %s", last.Sub(started))
	}
	timer := time.NewTimer(time.Until(last.Add(3 * time.Second)))
	defer timer.Stop()
	select {
	case <-tailComplete:
	case <-tailDone:
		t.Errorf("tail stopped before catching up: %v", tailErr)
	case <-timer.C:
		stopTail()
		<-tailDone
		t.Errorf("tail did not deliver every row within three seconds of the last receipt: %v", tailErr)
	}
	if !bulkBackfill && !t.Failed() {
		_, err = request(ctx, http.MethodPost, "/ingest", encodeCheckpointBatch(t, []store.Row{witness}), http.StatusNoContent)
		requireCheckpointOK(t, err)
		select {
		case <-tailDone:
			requireCheckpointOK(t, tailErr)
		case <-timer.C:
			t.Fatal("tail did not deliver the first row appended after catch-up")
		}
	}
	late := len(rows) - len(appendOrder)
	worstLag := time.Duration(0)
	firstLate, firstWaveLate := false, false
	for offset, i := range appendOrder {
		lag := max(0, arrivals[i].Sub(acks[i/batchRows]))
		worstLag = max(worstLag, lag)
		if lag > time.Second {
			late++
			if !firstLate {
				firstLate = true
				t.Logf("first late tail row: append ordinal %d, batch %d row %d, lag %s",
					seedRows+offset, i/batchRows, i%batchRows, lag)
				trace.Logf(ctx, "backfill.first-late-tail", "ordinal=%d batch=%d row=%d lag_ns=%d",
					seedRows+offset, i/batchRows, i%batchRows, lag.Nanoseconds())
			}
			if i < writers*batchRows && !firstWaveLate {
				firstWaveLate = true
				t.Errorf("first-wave tail row %d arrived %s after acknowledgment", i, lag)
			}
		}
	}
	if len(appendOrder) < len(rows) {
		t.Logf("first missing tail row: append ordinal %d", seedRows+len(appendOrder))
		trace.Logf(ctx, "backfill.first-missing-tail", "ordinal=%d", seedRows+len(appendOrder))
	}
	t.Logf("tail delivered %d of %d rows within one second of acknowledgment, maximum observed lag %v", len(rows)-late, len(rows), worstLag)
	if late*100 > len(rows) {
		t.Errorf("%d of %d tail rows were late or missing", late, len(rows))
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
		name    string
		samples []observation
		target  time.Duration
	}{
		{"recent raw", rawRecent, time.Millisecond}, {"recent OCSF", eventRecent, 10 * time.Millisecond},
		{"retained raw", rawRetained, 0}, {"retained OCSF", eventRetained, 0},
	} {
		if seedRows == 0 && len(surface.samples) == 0 {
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
