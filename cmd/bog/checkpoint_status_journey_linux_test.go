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
func TestSustainedCheckpointThroughput(t *testing.T) {
	if os.Getenv("BOG_DURABLE_INGEST_CHECK") != "1" {
		t.Skip("set BOG_DURABLE_INGEST_CHECK=1 to measure eight-writer durable ingest")
	}
	const seed, batch, writers = 200_000, 1000, 8
	const seedDeadline, ingestDeadline, coverageDeadline = 12 * time.Second, 15 * time.Second, 16 * time.Second
	total := 520_000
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
	for i := range payloads {
		rows := make([]store.Row, batch)
		for j := range rows {
			rows[j] = sustainedCheckpointRow(i*batch + j)
		}
		payloads[i] = encodePackedJourneyBatch(rows)
		wantRows[i] = rows
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	dir := privateDataDir(t)
	var base string
	var checkpointRows func(context.Context) (uint64, error)
	c := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 20}}
	defer c.CloseIdleConnections()
	if executable := os.Getenv("BOG_DURABLE_INGEST_EXECUTABLE"); executable != "" {
		digest, err := exec.CommandContext(ctx, "sha256sum", executable).Output()
		requireCheckpointOK(t, err)
		t.Logf("executable SHA-256 and path: %s", bytes.TrimSpace(digest))
		probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		requireCheckpointOK(t, err)
		addr := probe.Addr().(*net.TCPAddr)
		requireCheckpointOK(t, probe.Close())
		p := startChildWithReapTimeout(t, 2*time.Second, executable, dir, addr.String(), "")
		client := newServiceClient(addr.String())
		defer client.http.CloseIdleConnections()
		health, stop := context.WithTimeout(ctx, 5*time.Second)
		waitForCrashTestHealth(t, health, client, p, addr.Port)
		stop()
		base = client.base
		defer func() {
			c.CloseIdleConnections()
			start := time.Now()
			if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
				t.Errorf("shutdown: %v\n%s", err, p.logs.String())
			} else {
				t.Logf("SIGTERM to exit zero: %s", time.Since(start))
				if t.Failed() {
					t.Logf("child logs:\n%s", p.logs.String())
				}
			}
		}()
		checkpointRows = func(ctx context.Context) (uint64, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/checkpointz", nil)
			if err != nil {
				return 0, err
			}
			res, err := c.Do(req)
			if err != nil {
				return 0, err
			}
			var status checkpointStatus
			if res.StatusCode != http.StatusOK {
				return 0, errors.Join(fmt.Errorf("checkpointz: %s", res.Status), res.Body.Close())
			}
			err = json.NewDecoder(res.Body).Decode(&status)
			return status.Rows, errors.Join(err, res.Body.Close())
		}
	} else {
		t.Logf("executable: in-process fixture (%s)", os.Args[0])
		// Go test can trace the publisher in-process. Keep the same query
		// budgets as the executable for the concurrent route observations.
		config, err := parseFlags(nil, io.Discard)
		requireCheckpointOK(t, err)
		s, err := openRetained(dir)
		requireCheckpointOK(t, err)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			requireCheckpointOK(t, s.close(ctx))
		})
		probe, err := s.root.Open(".")
		requireCheckpointOK(t, err)
		h, api := newReadyHandler(ctx, config, s, probe, false)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			requireCheckpointOK(t, errors.Join(api.Close(ctx), probe.Close()))
		})
		s.startMaintenance(false)
		defer s.stopMaintenance()
		server := httptest.NewServer(h)
		defer server.Close()
		base = server.URL
		checkpointRows = func(context.Context) (uint64, error) { return s.checkpointStatus().Rows, nil }
	}
	progress := func(ctx context.Context) (uint64, uint64, error) {
		selected, err := checkpointRows(ctx)
		if err != nil {
			return 0, 0, err
		}
		// The atomically replaced WAL selector records committed rows
		// independently of the HTTP endpoint's selected checkpoint.
		data, err := os.ReadFile(filepath.Join(dir, wal.AuthorityName))
		if err != nil {
			return selected, 0, err
		}
		var record struct {
			Payload wal.Authority `json:"payload"`
		}
		if err := json.Unmarshal(data, &record); err != nil {
			return selected, 0, err
		}
		return selected, record.Payload.CommittedOrdinal, nil
	}

	send := func(ctx context.Context, first, last, n int, ack func(int)) {
		t.Helper()
		var group sync.WaitGroup
		for writer := range n {
			group.Go(func() {
				client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
				defer client.CloseIdleConnections()
				for i := first + writer; i < last; i += n {
					req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/ingest", bytes.NewReader(payloads[i]))
					if err != nil {
						t.Error(err)
						return
					}
					req.GetBody = nil
					res, err := client.Do(req)
					if err != nil {
						t.Error(err)
						return
					}
					b, err := io.ReadAll(res.Body)
					if err := errors.Join(err, res.Body.Close()); err != nil || res.StatusCode != http.StatusNoContent || len(b) != 0 {
						t.Errorf("ingest batch %d: %d %q %v", i, res.StatusCode, b, err)
						return
					}
					if ack != nil {
						ack(i)
					}
				}
			})
		}
		group.Wait()
	}
	wait := func(ctx context.Context, rows uint64) error {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		var last uint64
		for {
			got, err := checkpointRows(ctx)
			if err != nil {
				return fmt.Errorf("checkpoint last observed at %d waiting for %d: %w", last, rows, err)
			}
			last = got
			if got == rows {
				return nil
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
				return fmt.Errorf("checkpoint at %d waiting for %d: %w", got, rows, ctx.Err())
			}
		}
	}
	seedStart := time.Now()
	seedCtx, stopSeed := context.WithTimeout(ctx, seedDeadline)
	defer stopSeed()
	var seedACKs int
	send(seedCtx, 0, seed/batch, 1, func(int) { seedACKs++ })
	if err := wait(seedCtx, seed); err != nil || seedACKs != seed/batch {
		t.Fatalf("first failed gate: seed completed empty 204s=%d/%d after %s, %v",
			seedACKs, seed/batch, time.Since(seedStart), err)
	}
	stopSeed()
	t.Logf("seed checkpoint at %d after %s", seed, time.Since(seedStart))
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
		for _, want := range []string{"event: ready\n", "data: {}\n", "\n"} {
			ready, err := reader.ReadString('\n')
			if err != nil || ready != want {
				t.Fatalf("tail ready = %q %v; close: %v", ready, err, res.Body.Close())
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
		last := uint64(seed)
		probe := 0
		for {
			select {
			case <-tick.C:
				rows, err := checkpointRows(pollCtx)
				if err != nil && pollCtx.Err() == nil {
					t.Error(err)
				}
				if rows > last {
					values = append(values, advance{rows, time.Now()})
					last = rows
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
						t.Errorf("seed query %d, hit %t: %v %v", i, hit, got, err)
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
							t.Errorf("query batch %d: %d rows (want %d), %v", i, len(got), len(want), err)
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
	timedCtx, timedTask := trace.NewTask(ctx, "sustained-ingest")
	start := time.Now()
	ingestCtx, stopIngest := context.WithTimeout(ctx, ingestDeadline)
	send(ingestCtx, seed/batch, len(payloads), writers, func(i int) {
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
	fullACKs := len(timeline) == len(acks)-seed/batch
	if !fullACKs {
		t.Error("first failed gate: timed ingest did not acknowledge every request")
	} else if liveDone != nil && total == 2_200_000 && (len(selected) < 2 || rate < 1_152_865) {
		t.Error("first failed gate: candidate requires two checkpoint advances and at least 1,152,865 durable rows/s")
	}
	type coverageResult struct {
		selected, committed uint64
		elapsed             time.Duration
		err                 error
	}
	observed := make(chan coverageResult, 1)
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		deadline := lastACK.Add(coverageDeadline)
		if !fullACKs {
			deadline = start.Add(ingestDeadline + coverageDeadline)
		}
		finalCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		var last coverageResult
		for {
			selected, committed, err := progress(finalCtx)
			if err == nil {
				last = coverageResult{selected, committed, time.Since(lastACK), nil}
				if fullACKs && selected == uint64(total) {
					observed <- last
					return
				}
			} else if finalCtx.Err() == nil {
				last.err = err
				observed <- last
				return
			}
			select {
			case <-tick.C:
			case <-finalCtx.Done():
				last.err = finalCtx.Err()
				observed <- last
				return
			}
		}
	}()
	if liveDone != nil {
		select {
		case err := <-liveDone:
			t.Errorf("tail ended after %d rows: %v", liveRows.Load(), err)
		case <-time.After(time.Until(lastACK.Add(time.Second))):
			t.Logf("tail received %d rows within one second of the last ACK", liveRows.Load())
			stopLive()
			if err := <-liveDone; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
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
		t.Logf("exact within one second of ACK: tail=%d raw=%d both=%d out of %d", timely, visible.Load(), both, ackedRows)
		if both*100 < ackedRows*99 {
			t.Error("fewer than 99% of acknowledged rows visible within one second")
		}
	}
	result := <-observed
	t.Logf("coverage observation: selected=%d committed=%d after %s from last ACK, err=%v",
		result.selected, result.committed, result.elapsed, result.err)
	if !fullACKs {
		return
	}
	if result.err != nil {
		t.Errorf("16-second coverage deadline: selected %d of %d rows: %v", result.selected, total, result.err)
		// Keep observing to distinguish slow progress from a stuck publisher.
		requireCheckpointOK(t, wait(ctx, uint64(total)))
	}
	t.Logf("checkpoint reached %d rows after %s from the last ACK", total, time.Since(lastACK))
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	allocated, classes := packedAllocation(t, dir)
	du, err := exec.CommandContext(ctx, "du", "-s", "-B1", dir).Output()
	requireCheckpointOK(t, err)
	fields := bytes.Fields(du)
	if len(fields) != 2 {
		t.Fatalf("unexpected du output: %q", du)
	}
	t.Logf("allocated %d bytes by class: %v; du: %s", allocated, classes, fields[0])
}

func TestEncodedQueryPageUsesWholeCapturedFrame(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
	appendRows := func(first int) []store.Row {
		rows := make([]store.Row, 1000)
		for i := range rows {
			rows[i] = sustainedCheckpointRow(first + i)
		}
		batch, err := store.DecodeValidatedBatch(encodePackedJourneyBatch(rows))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))
		return rows
	}
	first := appendRows(0)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(first))}))
	tail := appendRows(len(first))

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
		line = fmt.Sprintf("Jan  2 00:%02d:%02d edge sshd[%d]: %s password for u%s from %s port 2222 ssh2",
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
