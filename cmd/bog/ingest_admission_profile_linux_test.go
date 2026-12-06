//go:build linux

package main

import (
	"bufio"
	"context"
	"crypto/sha256"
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
	"testing"
	"time"

	"bog/internal/store"
)

// Run with -trace to separate admission, group fill, commit barriers and
// checkpoint work. BOG_BACKFILL_ARCHIVE=1 adds archived serving, exact hot
// searches and a full SSE walk to the million-row, 32-writer Loghub case.
// Set BOG_BACKFILL_MIN_RATE to the larger of the matched buffered rate and
// the ext4 floor when qualifying a run on the required host.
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
	archive := os.Getenv("BOG_BACKFILL_ARCHIVE") == "1"
	external := os.Getenv("BOG_BACKFILL_VL_URL")
	if archive && (rows != 1_000_000 || writers != 32) {
		t.Fatal("the archive profile requires one million rows and 32 writers")
	}
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var base string
	var process *child
	var dir string
	var probes *archiveBackfillProbes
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
	var flags []string
	if archive && external == "" {
		_, server := startLiveArchiveObjects(t)
		flags = append(flags, "-archive-url", server.URL+"/logs/test")
	}
	if external != "" {
		u, err := url.Parse(external)
		requireCheckpointOK(t, err)
		if u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			t.Fatal("VictoriaLogs URL must name a local IPv4 loopback listener")
		}
		base, ingestPath, receipt = external, "/insert/jsonline?_time_field=ts&_msg_field=line", http.StatusOK
		waitBackfillVictoriaRows(t, client, base, 0, 5*time.Second)
	} else {
		dir = privateDataDir(t)
		if os.Getenv("BOG_BACKFILL_TRACE") == "1" {
			base = startTraceBackfillListener(t, dir, flags...)
		} else {
			binary := os.Getenv("BOG_BACKFILL_BINARY")
			if binary == "" {
				binary = buildVolumeTestBinary(t)
			}
			wire, err := exec.CommandContext(ctx, "sha256sum", binary).Output()
			requireCheckpointOK(t, err)
			t.Logf("binary %s", strings.TrimSpace(string(wire)))
			service, child := startMetricsServer(t, binary, dir, append(flags, "-ocsf=true")...)
			base, process = service.base, child
		}
		if archive {
			probes = startArchiveBackfillProbes(t, ctx, client, base, batches)
		}
	}
	var group, ready sync.WaitGroup
	receipts := make([]time.Time, len(batches))
	uploads := make([]time.Duration, len(batches))
	roundTrips := make([]time.Duration, len(batches))
	ready.Add(writers)
	barrier := make(chan struct{})
	for writer := range writers {
		group.Go(func() {
			ready.Done()
			<-barrier
			for i := writer; i < len(batches); i += writers {
				ack, upload, total, err := postBackfillBatch(ctx, client, base+ingestPath, i, batches[i], receipt)
				if err != nil {
					t.Errorf("batch %d: %v", i, err)
					cancel()
					return
				}
				receipts[i], uploads[i], roundTrips[i] = ack, upload, total
				if probes != nil && archiveBackfillProbeBatch(i, writers) {
					probes.searches <- backfillSearchSample{batch: i, ack: ack}
				}
			}
		})
	}
	ready.Wait()
	start := time.Now()
	close(barrier)
	group.Wait()
	if slices.Contains(receipts, time.Time{}) {
		return
	}
	if probes != nil {
		probes.finish(start, receipts, writers)
	}
	last := slices.MaxFunc(receipts, time.Time.Compare)
	elapsed := last.Sub(start)
	rate := float64(rows) / elapsed.Seconds()
	t.Logf("%d rows in %s (%.0f rows/s); client upload p95 %s, complete receipt p95 %s",
		rows, elapsed, rate, backfillP95(uploads), backfillP95(roundTrips))
	if minimum := os.Getenv("BOG_BACKFILL_MIN_RATE"); minimum != "" && receipt == http.StatusNoContent {
		floor, err := strconv.ParseUint(minimum, 10, 64)
		requireCheckpointOK(t, err)
		if rate < float64(floor) {
			t.Errorf("durable rate %.0f rows/s is below %d rows/s", rate, floor)
		}
	}
	if receipt == http.StatusOK {
		if elapsed > 12*time.Second {
			t.Fatalf("VictoriaLogs intake took %s", elapsed)
		}
		deadline := last.Add(12 * time.Second)
		waitBackfillVictoriaRows(t, client, base, rows, time.Until(deadline))
		t.Logf("VictoriaLogs counted %d rows by %s after the final receipt", rows, time.Since(last))
		logBackfillDiskAt(t, ctx, os.Getenv("BOG_BACKFILL_VL_DATA_DIR"), deadline)
		if pid := os.Getenv("BOG_BACKFILL_VL_PID"); pid != "" {
			n, err := strconv.Atoi(pid)
			requireCheckpointOK(t, err)
			logBackfillPeakRSS(t, n)
		}
		return
	}
	deadline := last.Add(12 * time.Second)
	checkpointCtx, stopCheckpoint := context.WithDeadline(ctx, deadline)
	defer stopCheckpoint()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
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
			t.Logf("checkpoint selected ordinal %d after %s, stored bytes %d", status.Rows, time.Since(start)-elapsed, status.StoredBytes)
			if process != nil {
				if archive {
					logBackfillDiskAt(t, ctx, dir, deadline)
				}
				checkCheckpointProcessMemory(t, process)
			}
			return
		}
		select {
		case <-checkpointCtx.Done():
			t.Fatalf("checkpoint covers %d/%d rows", status.Rows, rows)
		case <-poll.C:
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

func postBackfillBatch(ctx context.Context, client *http.Client, target string, batch int, data []byte, status int) (ack time.Time, upload, total time.Duration, err error) {
	started := time.Now()
	var wrote atomic.Int64
	ctx = traceBackfillUpload(ctx, batch, len(data))
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				wrote.Store(int64(time.Since(started)))
			}
		},
	})
	_, err = liveArchiveRequest(ctx, client, http.MethodPost, target, data, status)
	if err != nil {
		return time.Time{}, 0, 0, err
	}
	ack = time.Now()
	if trace.IsEnabled() {
		trace.Logf(ctx, "backfill.client-ack", "batch=%d age-ns=%d", batch, time.Since(ack).Nanoseconds())
	}
	return ack, time.Duration(wrote.Load()), ack.Sub(started), nil
}

func backfillP95(samples []time.Duration) time.Duration {
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	return sorted[(95*len(sorted)+99)/100-1]
}

func logBackfillDiskAt(t *testing.T, ctx context.Context, dir string, at time.Time) {
	t.Helper()
	if dir == "" {
		return
	}
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
		logBackfillDisk(t, ctx, dir)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func logBackfillPeakRSS(t *testing.T, pid int) {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	requireCheckpointOK(t, err)
	for line := range strings.SplitSeq(string(b), "\n") {
		if value, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			t.Logf("peak RSS %s", strings.TrimSpace(value))
			return
		}
	}
	t.Fatal("missing VmHWM in process status")
}

type backfillSearchSample struct {
	batch int
	ack   time.Time
}

// Sample all 32 writers every eighth upload wave, matching the mixed Loghub
// backfill pattern and including the newer date from writer 31.
func archiveBackfillProbeBatch(batch, writers int) bool {
	return (batch/writers)%8 == 0
}

func TestArchiveBackfillProbeBatches(t *testing.T) {
	var sampled []int
	for batch := range 1_000 {
		if archiveBackfillProbeBatch(batch, 32) {
			sampled = append(sampled, batch)
		}
	}
	var want []int
	for _, start := range []int{0, 256, 512, 768} {
		for i := range 32 {
			want = append(want, start+i)
		}
	}
	if !slices.Equal(sampled, want) {
		t.Fatalf("sampled batches = %v, want %v", sampled, want)
	}
}

type backfillSearchResult struct {
	completed time.Time
	lag       time.Duration
}

type archiveBackfillProbes struct {
	t                      *testing.T
	ctx                    context.Context
	tail                   backfillTailProbe
	stopTail               context.CancelFunc
	tailComplete, tailDone chan struct{}
	tailStop               string
	tailErr                error
	searches               chan backfillSearchSample
	searchDone             chan struct{}
	searchMu               sync.Mutex
	searchResults          [2][]backfillSearchResult
	closeSearches          func()
}

func startArchiveBackfillProbes(t *testing.T, ctx context.Context, client *http.Client, base string, batches [][]byte) *archiveBackfillProbes {
	t.Helper()
	rows := make([]store.Row, 0, len(batches)*1000)
	for i, data := range batches {
		batch, err := store.DecodeIngest(data)
		requireCheckpointOK(t, err)
		if len(batch) != 1000 || !strings.Contains(batch[0].Line, fmt.Sprintf(" for witness%d from ", i)) {
			t.Fatalf("batch %d is missing its mixed Loghub SSH witness", i)
		}
		rows = append(rows, batch...)
	}
	tailCtx, stopTail := context.WithCancel(ctx)
	t.Cleanup(stopTail)
	res, scan := openLiveArchiveTail(t, tailCtx, stopTail, client.Transport, base)
	p := &archiveBackfillProbes{
		t: t, ctx: ctx, stopTail: stopTail, tailComplete: make(chan struct{}), tailDone: make(chan struct{}),
		searches: make(chan backfillSearchSample, len(batches)), searchDone: make(chan struct{}),
		tail: backfillTailProbe{epoch: rows[31_000].TS.Truncate(24 * time.Hour), rows: rows, batchRows: 1000,
			arrivals: make([]time.Time, len(rows)), appendOrder: make([]int, 0, len(rows))},
	}
	p.closeSearches = sync.OnceFunc(func() { close(p.searches) })
	t.Cleanup(func() {
		p.closeSearches()
		p.stopTail()
		<-p.tailDone
		<-p.searchDone
	})
	go func() {
		defer close(p.tailDone)
		p.tailStop, p.tailErr = p.tail.read(tailCtx, scan, nil, 0, p.tailComplete)
		p.tailErr = errors.Join(p.tailErr, res.Body.Close())
	}()
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for sample := range p.searches {
				if ctx.Err() != nil {
					return
				}
				p.checkSearch(client, base, sample)
			}
		})
	}
	go func() {
		readers.Wait()
		close(p.searchDone)
	}()
	return p
}

func (p *archiveBackfillProbes) checkSearch(client *http.Client, base string, sample backfillSearchSample) {
	for i, route := range []string{"/query", "/events"} {
		index := sample.batch * p.tail.batchRows
		if i == 0 {
			index++
		}
		row := p.tail.rows[index]
		params := url.Values{"start": {row.TS.Format(time.RFC3339Nano)}, "end": {row.TS.Add(time.Microsecond).Format(time.RFC3339Nano)}, "limit": {"2"}}
		user := "witness" + strconv.Itoa(sample.batch)
		if i == 1 {
			params.Set("class_uid", "3002")
			params.Set("user.name", user)
			params.Set("status_id", "1")
		}
		body, err := liveArchiveRequest(p.ctx, client, http.MethodGet, base+route+"?"+params.Encode(), nil, http.StatusOK)
		completed := time.Now()
		lag := completed.Sub(sample.ack)
		if err != nil {
			p.t.Errorf("batch %d %s response at ACK+%s: %v", sample.batch, route, lag, err)
			continue
		}
		var result struct {
			store.Row
			Event struct {
				Class  int `json:"class_uid"`
				Status int `json:"status_id"`
				User   struct{ Name string }
				Source struct{ IP string } `json:"src_endpoint"`
			}
		}
		if err := json.Unmarshal(body, &result); err != nil || result.Row != row || i == 1 &&
			(result.Event.Class != 3002 || result.Event.Status != 1 || result.Event.User.Name != user || result.Event.Source.IP != "192.0.2.10") {
			p.t.Errorf("batch %d %s: want exact row and projection, got %q (%v)", sample.batch, route, body, err)
			continue
		}
		p.searchMu.Lock()
		p.searchResults[i] = append(p.searchResults[i], backfillSearchResult{completed: completed, lag: lag})
		p.searchMu.Unlock()
		if trace.IsEnabled() {
			trace.Logf(p.ctx, "backfill.client-search", "batch=%d route=%s row=%d lag-ns=%d", sample.batch, route, index, lag.Nanoseconds())
		}
	}
}

func (p *archiveBackfillProbes) finish(start time.Time, receipts []time.Time, writers int) {
	p.closeSearches()
	last := slices.MaxFunc(receipts, time.Time.Compare)
	deadline := last.Add(time.Second)
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-p.tailComplete:
	case <-p.tailDone:
	case <-timer.C:
		p.t.Error("tail did not deliver the full corpus by the final ACK deadline")
	case <-p.ctx.Done():
		p.t.Error(p.ctx.Err())
	}
	p.stopTail()
	<-p.tailDone
	p.tail.report(p.t, p.ctx, start, receipts, writers, p.tailStop, p.tailErr)
	if len(p.tail.appendOrder) == len(p.tail.rows) {
		final := p.tail.arrivals[p.tail.appendOrder[len(p.tail.appendOrder)-1]]
		p.t.Logf("last exact SSE row at final ACK+%s", final.Sub(last))
		if final.After(deadline) {
			p.t.Error("last exact SSE row arrived after the final ACK deadline")
		}
	}
	seen := make([]bool, len(receipts))
	for i := 0; i < len(p.tail.appendOrder); i += p.tail.batchRows {
		batch := p.tail.appendOrder[i] / p.tail.batchRows
		if batch >= writers && !seen[batch-writers] {
			p.t.Errorf("tail delivered batch %d before the preceding batch from writer %d", batch, batch%writers)
			break
		}
		seen[batch] = true
	}
	<-p.searchDone
	for i, route := range []string{"raw", "OCSF"} {
		const expected = 128
		results := p.searchResults[i]
		var during, timely int
		lags := make([]time.Duration, 0, len(results))
		for _, result := range results {
			if result.completed.Before(last) {
				during++
			}
			if result.lag <= time.Second {
				timely++
			}
			lags = append(lags, result.lag)
		}
		if len(results) != expected || during == 0 || timely*100 < expected*99 {
			p.t.Errorf("%s matched %d/%d exact searches, %d before final ACK and %d by ACK+1s",
				route, len(results), expected, during, timely)
		}
		if len(lags) != 0 {
			p.t.Logf("%s matched %d/%d exact searches, %d before final ACK and %d by ACK+1s. ACK to full response p95 %s, max %s",
				route, len(results), expected, during, timely, backfillP95(lags), slices.Max(lags))
		}
	}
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
	return startTraceBackfillListener(t, privateDataDir(t))
}

func startTraceBackfillListener(t *testing.T, dir string, flags ...string) string {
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
	cfg, err := parseFlags(append([]string{"-ocsf=true", "-data-dir", dir}, flags...), io.Discard)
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
	server := httptest.NewUnstartedServer(h)
	server.Config = newHTTPServer(h)
	server.Config.BaseContext = func(net.Listener) context.Context { return serveCtx }
	server.Start()
	t.Cleanup(func() {
		s.stopMaintenance()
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
