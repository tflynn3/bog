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
	const writers, seedRows = 32, 32_000
	batchRows := 256
	rounds, sampleEvery := 4, 2
	pacing := 100 * time.Millisecond
	if os.Getenv("BOG_BACKFILL_LATENCY_CHECK") == "1" {
		rounds, sampleEvery = 20, 4
	}
	var mixed []string
	if dir := os.Getenv("BOG_BACKFILL_LOGHUB"); dir != "" {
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
	if os.Getenv("BOG_BACKFILL_TRACE") == "1" {
		client.base = traceBackfillListener(t)
	} else {
		client, child = startMetricsServer(t, buildVolumeTestBinary(t), privateDataDir(t), "-ocsf=true")
	}
	client.http = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: writers + 4}}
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
		_, err := request(ctx, http.MethodPost, "/ingest", encodeCheckpointBatch(t, batch), http.StatusNoContent)
		requireCheckpointOK(t, err)
	}
	if child != nil {
		if got := waitForCrashCheckpoint(t, ctx, client, child, seedRows); got != seedRows {
			t.Fatalf("checkpoint covers %d rows, want %d", got, seedRows)
		}
	} else {
		for {
			body, err := request(ctx, http.MethodGet, "/checkpointz", nil, http.StatusOK)
			requireCheckpointOK(t, err)
			var status checkpointStatus
			requireCheckpointOK(t, json.Unmarshal(body, &status))
			if status.Rows == seedRows {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	rows := make([]store.Row, writers*rounds*batchRows)
	payloads := make([][]byte, writers*rounds)
	for b := range payloads {
		batch := rows[b*batchRows : (b+1)*batchRows]
		for i := range batch {
			batch[i], _ = backfillVisibilityRow(seedRows+b*batchRows+i, b%writers == writers-1)
			if len(mixed) != 0 && i != 0 {
				batch[i].Line = mixed[(b*batchRows+i)%len(mixed)]
			}
		}
		payloads[b] = encodeCheckpointBatch(t, batch)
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
	if res.StatusCode != http.StatusOK || !scan.Scan() || scan.Text() != "event: ready" || !scan.Scan() || len(scan.Bytes()) != 0 || !readyTimeout.Stop() {
		t.Fatalf("tail did not become ready: %s %q, scan: %v; close: %v", res.Status, scan.Text(), scan.Err(), res.Body.Close())
	}
	arrivals := make([]time.Time, len(rows))
	tailComplete, tailDone := make(chan struct{}), make(chan struct{})
	var tailErr error
	witness := store.Row{TS: eventEpoch, Line: "after full backfill tail delivery"}
	go func() {
		defer close(tailDone)
		tailErr = func() (err error) {
			defer func() { err = errors.Join(err, res.Body.Close()) }()
			received, previous := 0, -1
			for scan.Scan() {
				data, ok := bytes.CutPrefix(scan.Bytes(), []byte("data: "))
				if !ok {
					return fmt.Errorf("unexpected SSE frame %q", scan.Bytes())
				}
				var row store.Row
				if err := json.Unmarshal(data, &row); err != nil {
					return err
				}
				if !scan.Scan() || len(scan.Bytes()) != 0 {
					return fmt.Errorf("incomplete SSE frame at ordinal %d: %v", seedRows+received, scan.Err())
				}
				if received == len(rows) && row == witness {
					return nil
				}
				base := eventEpoch
				if row.TS.Before(eventEpoch) {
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
				arrivals[i] = time.Now()
				if trace.IsEnabled() && (i%batchRows == 0 || i%batchRows == batchRows-1) {
					trace.Logf(ctx, "backfill.client-tail", "batch=%d row=%d ordinal=%d", i/batchRows, i%batchRows, seedRows+received)
				}
				received++
				if received == len(rows) {
					close(tailComplete)
				}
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
		dispatch, firstByte, full time.Duration
		completed                 time.Time
	}
	var rawRecent, eventRecent, rawRetained, eventRetained []observation
	var sampleMu sync.Mutex
	acks := make([]time.Time, len(payloads))
	probes := make(chan int, len(payloads))
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for b := range probes {
				for _, point := range []struct {
					index      int
					row        store.Row
					raw, event *[]observation
				}{
					{seedRows + b*batchRows, rows[b*batchRows], &rawRecent, &eventRecent},
					{2 * b, seed[2*b], &rawRetained, &eventRetained},
				} {
					params := url.Values{
						"start": {point.row.TS.Format(time.RFC3339Nano)}, "end": {point.row.TS.Add(time.Microsecond).Format(time.RFC3339Nano)}, "limit": {"2"},
					}
					for _, route := range []string{"/query", "/events"} {
						_, user := backfillVisibilityRow(point.index, false)
						samples := point.raw
						params.Set("contains", user)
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
							WroteRequest:         func(httptrace.WroteRequestInfo) { wrote.Store(int64(time.Since(start))) },
							GotFirstResponseByte: func() { first.Store(int64(time.Since(start))) },
						})
						body, err := request(traced, http.MethodGet, route+"?"+params.Encode(), nil, http.StatusOK)
						now := time.Now()
						if trace.IsEnabled() {
							trace.Logf(queryCtx, "backfill.client-search", "batch=%d route=%s row=%d", b, route, point.index)
						}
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
						if err := dec.Decode(&result); err != nil || !result.TS.Equal(point.row.TS) || result.Line != point.row.Line || dec.Decode(new(json.RawMessage)) != io.EOF {
							t.Errorf("batch %d %s: want one exact row %+v, got %q (%v)", b, route, point.row, body, err)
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
						sampleMu.Lock()
						dispatch := wrote.Load()
						*samples = append(*samples, observation{time.Duration(dispatch), time.Duration(max(0, first.Load()-dispatch)), now.Sub(start), now})
						sampleMu.Unlock()
					}
				}
			}
		})
	}
	var intake sync.WaitGroup
	begin := make(chan struct{})
	for w := range writers {
		intake.Go(func() {
			<-begin
			for j := range rounds {
				start, b := time.Now(), w+j*writers
				if _, err := request(ctx, http.MethodPost, "/ingest", payloads[b], http.StatusNoContent); err != nil {
					t.Errorf("batch %d: %v", b, err)
					return
				}
				acks[b] = time.Now()
				if trace.IsEnabled() {
					trace.Logf(ctx, "backfill.client-ack", "batch=%d", b)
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
	t.Logf("%d rows acknowledged in %s (%.0f rows/s)", len(rows), last.Sub(started), float64(len(rows))/last.Sub(started).Seconds())
	if t.Failed() {
		return
	}
	timer := time.NewTimer(time.Until(last.Add(3 * time.Second)))
	defer timer.Stop()
	select {
	case <-tailComplete:
	case <-tailDone:
		t.Fatalf("tail stopped before catching up: %v", tailErr)
	case <-timer.C:
		t.Fatal("tail did not deliver every row within three seconds of the last receipt")
	}
	_, err = request(ctx, http.MethodPost, "/ingest", encodeCheckpointBatch(t, []store.Row{witness}), http.StatusNoContent)
	requireCheckpointOK(t, err)
	select {
	case <-tailDone:
		requireCheckpointOK(t, tailErr)
	case <-timer.C:
		t.Fatal("tail did not deliver the first row appended after catch-up")
	}
	late := 0
	for i, at := range arrivals {
		if at.Sub(acks[i/batchRows]) > time.Second {
			late++
			if i < writers*batchRows {
				t.Fatalf("first-wave tail row %d arrived %v after acknowledgment", i, at.Sub(acks[i/batchRows]))
			}
		}
	}
	t.Logf("tail delivered %d of %d rows within one second of acknowledgment", len(rows)-late, len(rows))
	if late*100 > len(rows) {
		t.Errorf("tail delivered %d of %d rows late", late, len(rows))
	}
	if rounds == 20 {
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
		if want := writers * ((rounds + sampleEvery - 1) / sampleEvery); len(surface.samples) != want {
			t.Fatalf("%s returned %d exact results, want %d", surface.name, len(surface.samples), want)
		}
		if !slices.ContainsFunc(surface.samples, func(o observation) bool { return o.completed.Before(last) }) {
			t.Errorf("%s returned no complete results during intake", surface.name)
		}
		full := p95(surface.samples, func(o observation) time.Duration { return o.full })
		t.Logf("%s p95: dispatch %v, request to first byte %v, full %v", surface.name,
			p95(surface.samples, func(o observation) time.Duration { return o.dispatch }),
			p95(surface.samples, func(o observation) time.Duration { return o.firstByte }), full)
		if rounds == 20 && surface.target > 0 && full > surface.target {
			t.Errorf("%s p95 %v exceeds %v", surface.name, full, surface.target)
		}
	}
	if len(mixed) != 0 {
		checkpointCtx, cancel := context.WithDeadline(ctx, last.Add(12*time.Second))
		defer cancel()
		var status checkpointStatus
		want := uint64(seedRows + len(rows) + 1)
		waitPackedCondition(t, checkpointCtx, func() bool {
			body, err := request(checkpointCtx, http.MethodGet, "/checkpointz", nil, http.StatusOK)
			requireCheckpointOK(t, err)
			requireCheckpointOK(t, json.Unmarshal(body, &status))
			return status.Rows == want
		})
		t.Logf("checkpoint covered %d rows by %s after the final intake acknowledgment (%d segment bytes)",
			status.Rows, time.Since(last), status.StoredBytes)
	}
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
