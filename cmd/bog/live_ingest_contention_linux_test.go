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
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
)

func startLiveArchiveObjects(t *testing.T) (*searchObjectServer, *httptest.Server) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	objects := &searchObjectServer{archiveObjectServer: &archiveObjectServer{t: t, objects: make(map[string][]byte)}}
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	return objects, server
}

func liveArchiveRequest(ctx context.Context, client *http.Client, method, path string, data []byte, code int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(res.Body)
	if err := errors.Join(err, res.Body.Close()); err != nil {
		return nil, err
	}
	if res.StatusCode != code || code == http.StatusNoContent && len(body) != 0 {
		return nil, fmt.Errorf("%s %s: %s %q", method, path, res.Status, body)
	}
	return body, nil
}

func openLiveArchiveTail(t *testing.T, ctx context.Context, stop context.CancelFunc, transport http.RoundTripper, base string) (*http.Response, *bufio.Scanner) {
	t.Helper()
	timeout := time.AfterFunc(time.Second, stop)
	defer timeout.Stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/tail", nil)
	requireCheckpointOK(t, err)
	res, err := (&http.Client{Transport: transport}).Do(req)
	requireCheckpointOK(t, err)
	scan := newBackfillSSEScanner(res.Body)
	if res.StatusCode != http.StatusOK || !scan.Scan() || scan.Text() != "event: ready" || !timeout.Stop() {
		t.Fatalf("tail did not become ready: %s %q, scan: %v, close: %v", res.Status, scan.Text(), scan.Err(), res.Body.Close())
	}
	return res, scan
}

func waitLiveArchiveCheckpoint(t *testing.T, ctx context.Context, client *http.Client, base string, rows uint64) checkpointStatus {
	t.Helper()
	deadline, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	retry := time.NewTicker(20 * time.Millisecond)
	defer retry.Stop()
	for {
		body, err := liveArchiveRequest(deadline, client, http.MethodGet, base+"/checkpointz", nil, http.StatusOK)
		requireCheckpointOK(t, err)
		var status checkpointStatus
		requireCheckpointOK(t, json.Unmarshal(body, &status))
		if status.Rows == rows && status.OrdinaryWALRetired {
			return status
		}
		select {
		case <-deadline.Done():
			t.Fatalf("checkpoint covers %d of %d rows: %v", status.Rows, rows, deadline.Err())
		case <-retry.C:
		}
	}
}

func TestUnorderedCheckpointRemainsDueDuringRawQueries(t *testing.T) {
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	line := strings.Repeat("x", 1<<20)
	for i := range 5 {
		rows := []store.Row{{TS: eventEpoch.Add(-time.Duration(i) * time.Second), Line: line}}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}
	preparing := s.wal.TrackIngestPreparation()
	defer preparing.Close()
	s.wal.ObserveRawQuery()
	var idle idleObservation
	if job := s.nextCompaction(t.Context(), false, &idle); !job.active || job.cutoff != 3 {
		t.Fatalf("checkpoint job = %+v, want a bounded advance of the first three frames", job)
	}
}

func TestLiveIngestDuringArchiveReads(t *testing.T) {
	count, probes := 1024, 3
	full := os.Getenv("BOG_LIVE_ARCHIVE_FULL") == "1"
	if full {
		count, probes = 16_384, 20
	}
	for _, tc := range []struct {
		name string
		line func(int, string) string
	}{
		{"Kubernetes JSON", func(i int, hash string) string {
			fields := [...]string{
				fmt.Sprintf(`{"us":%d}`, i%30001), `{"ok":true}`, fmt.Sprintf(`{"route":"/v2/%s"}`, hash),
				fmt.Sprintf(`{"retries":%d}`, i%7), `{"labels":["edge","prod"]}`,
			}
			k := i % len(fields)
			return fmt.Sprintf(`{"trace_id":"%s","pod":"api-%d","k%d":%s}`, hash, i%128, k, fields[k])
		}},
		{"Multiline trace", func(i int, hash string) string {
			return fmt.Sprintf("trace_id=%s request %d failed\n\t at edge.Handle(request.go:%d)\ncaused by \"upstream timeout\"", hash, i, i%128)
		}},
		{"Skewed tenants", func(i int, hash string) string {
			tenant := "primary"
			if i%16 == 0 {
				tenant = fmt.Sprintf("tenant-%d", i/16%128)
			}
			return fmt.Sprintf(`{"tenant":"%s","trace_id":"%s","message":"request %d"}`, tenant, hash, i)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { exerciseLiveArchiveReads(t, count, probes, tc.line) })
		if !full {
			break
		}
	}
}

func exerciseLiveArchiveReads(t *testing.T, count, probes int, line func(int, string) string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	objects, server := startLiveArchiveObjects(t)
	dir := privateDataDir(t)
	base := startArchiveContentionListener(t, dir, server.URL)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 4}}
	defer client.CloseIdleConnections()
	start, end := eventEpoch, eventEpoch.Add(72*time.Hour)
	rows := make([]store.Row, count)
	hashes := make([]string, count)
	for i := range rows {
		hashes[i] = fmt.Sprintf("%x", sha256.Sum256([]byte(strconv.Itoa(i))))
		rows[i] = store.Row{TS: start.Add(time.Duration(i) * time.Millisecond), Line: line(i, hashes[i])}
	}
	for batch := range slices.Chunk(rows, 512) {
		_, err := liveArchiveRequest(ctx, client, http.MethodPost, base+"/ingest", encodeBackfillBatch(batch), http.StatusNoContent)
		requireCheckpointOK(t, err)
	}
	sealed := waitLiveArchiveCheckpoint(t, ctx, client, base, uint64(count))
	pre := duAllocatedBytes(t, dir)
	cutoff := url.QueryEscape(end.Format(time.RFC3339Nano))
	data, err := liveArchiveRequest(ctx, client, http.MethodPost, base+"/archive/offload?before="+cutoff, nil, http.StatusOK)
	requireCheckpointOK(t, err)
	var receipt history.ArchiveReceipt
	requireCheckpointOK(t, json.Unmarshal(data, &receipt))
	if receipt != (history.ArchiveReceipt{NewRows: uint64(count), ArchivedRows: uint64(count)}) {
		t.Fatalf("offload receipt = %+v, want %d archived rows", receipt, count)
	}
	waitForArchiveReclaim(t, ctx, filepath.Join(dir, sealed.OldestArchiveID))
	var objectBytes uint64
	objects.mu.Lock()
	for _, data := range objects.objects {
		objectBytes += uint64(len(data))
	}
	objects.mu.Unlock()
	if objectBytes == 0 {
		t.Fatal("no archived objects")
	}
	objects.takeTraffic()

	tailCtx, stopTail := context.WithCancel(ctx)
	defer stopTail()
	frames := readLiveArchiveTail(t, tailCtx, stopTail, client.Transport, base)
	family := o3Family{name: "selective archive read", probes: make([]o3Probe, 0, probes)}
	response, ingest := make([]time.Duration, probes), make([]time.Duration, probes)
	search, delivery := make([]time.Duration, probes), make([]time.Duration, probes)
	var transferred int64
	for k := range probes {
		i := (2*k + 1) * count / (2 * probes)
		params := o3Bounds(rows[i].TS.Add(-2*time.Millisecond), rows[i].TS.Add(3*time.Millisecond))
		params.Set("contains", hashes[i][8:24])
		path := "/query?" + params.Encode()
		family.probes = append(family.probes, o3Probe{Params: params, Want: rows[i : i+1]})
		stamp := end.Add(time.Duration(k) * time.Second)
		first := store.Row{TS: stamp.Add(time.Millisecond), Line: liveArchiveSSH(k, "first")}
		second := store.Row{TS: stamp, Line: liveArchiveSSH(k, "second")}
		last := store.Row{TS: first.TS, Line: liveArchiveSSH(k, "last")}
		hot := []store.Row{first, second, second, last}
		response[k], ingest[k], search[k], delivery[k] = exerciseHeldArchiveRead(t, ctx, client, objects, base, path, rows[i], hot, frames)
		traffic := objects.takeTraffic()
		if traffic.ranges == 0 || traffic.ranged == 0 || traffic.body != traffic.ranged {
			t.Fatalf("cold read did not transfer verified ranges: %+v", traffic)
		}
		transferred += traffic.ranged
	}
	waitLiveArchiveCheckpoint(t, ctx, client, base, uint64(count+probes*hotRows))
	local := duAllocatedBytes(t, dir)
	p95 := backfillP95(response[:])
	t.Logf("%d held reads; full response p95 %s, hot receipt p95 %s, ACK to exact raw and OCSF p95 %s, ACK to SSE p95 %s; S3 transfer %d bytes, pre-offload local %d bytes, local %d bytes, object bytes %d, combined %d bytes",
		probes, p95, backfillP95(ingest), backfillP95(search), backfillP95(delivery), transferred, pre, local, objectBytes, local+objectBytes)
	if p95 >= time.Second {
		t.Fatalf("cold response p95 = %s, want under one second", p95)
	}
	if local >= pre {
		t.Fatal("archive did not reclaim local allocation")
	}
	checkPinnedArchiveReclaim(t, ctx, client, objects, base, dir, count, probes*hotRows, end, rows[0], frames)
	if os.Getenv("BOG_LIVE_ARCHIVE_COMPARE") == "1" {
		compareLiveArchiveLocal(t, rows, family, local+objectBytes)
	}
	if os.Getenv("BOG_LIVE_ARCHIVE_DUCKDB") == "1" {
		compareLiveArchiveTransfer(t, rows, family, transferred)
	}
}

func checkPinnedArchiveReclaim(t *testing.T, ctx context.Context, client *http.Client, objects *searchObjectServer,
	base, dir string, archived, local int, end time.Time, cold store.Row, frames <-chan liveArchiveFrame,
) {
	t.Helper()
	// At this point only the second checkpoint's run is local. The cold
	// request fixes that mixed placement before the second offload installs.
	runs, err := filepath.Glob(filepath.Join(dir, "bog-segment-*"))
	requireCheckpointOK(t, err)
	runs = slices.DeleteFunc(runs, func(path string) bool {
		return len(strings.TrimPrefix(filepath.Base(path), "bog-segment-")) != 32
	})
	if len(runs) != 1 {
		t.Fatalf("expected one local sealed run, got %q", runs)
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	bounds := remoteArchiveBounds(cold.TS, cold.TS.Add(time.Millisecond))
	body, _ := withHeldArchiveRead(t, ctx, &http.Client{Transport: client.Transport}, objects, base+"/query?"+bounds, func() {
		marker := store.Row{TS: end.Add(48 * time.Hour), Line: liveArchiveSSH(0, "after-checkpoint")}
		offload := "/archive/offload?before=" + url.QueryEscape(end.Add(24*time.Hour).Format(time.RFC3339Nano))
		data, err := liveArchiveRequest(ctx, client, http.MethodPost, base+offload, nil, http.StatusOK)
		requireCheckpointOK(t, err)
		var receipt history.ArchiveReceipt
		requireCheckpointOK(t, json.Unmarshal(data, &receipt))
		if receipt != (history.ArchiveReceipt{NewRows: uint64(local), ArchivedRows: uint64(archived + local)}) {
			t.Fatalf("second offload receipt = %+v", receipt)
		}
		receiptCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, err = liveArchiveRequest(receiptCtx, client, http.MethodPost, base+"/ingest", encodeBackfillBatch([]store.Row{marker}), http.StatusNoContent)
		requireCheckpointOK(t, err)
		requireLiveArchiveFrame(t, receiptCtx, frames, marker, time.Now())
		waitLiveArchiveCheckpoint(t, ctx, client, base, uint64(archived+local+1))
		if _, err := os.Stat(runs[0]); err != nil {
			t.Fatalf("lookup lost its captured local run before release: %v", err)
		}
	})
	requireRawEventRows(t, bytes.NewReader(body), []store.Row{cold})
	waitForArchiveReclaim(t, ctx, runs[0])
}

func compareLiveArchiveLocal(t *testing.T, rows []store.Row, family o3Family, combined uint64) {
	t.Helper()
	binary, baseline := os.Getenv("BOG_BACKFILL_BINARY"), os.Getenv("BOG_LIVE_ARCHIVE_V83")
	if binary == "" || baseline == "" {
		t.Fatal("local comparison requires BOG_BACKFILL_BINARY and BOG_LIVE_ARCHIVE_V83")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	for _, build := range []struct{ name, path string }{{"v8.3.0", baseline}, {"candidate", binary}} {
		elapsed, local, p95 := measureO3Local(t, ctx, build.path, rows, 512, []o3Family{family})
		t.Logf("%s local intake %.0f rows/s, exact full-body p95 %s, allocation %d bytes (candidate local plus object bytes %d)",
			build.name, float64(len(rows))/elapsed.Seconds(), p95[0], local, combined)
	}
}

func compareLiveArchiveTransfer(t *testing.T, rows []store.Row, family o3Family, transferred int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	parquet := prepareO3Parquet(t, rows, false)
	objects := &searchObjectServer{parquet: http.StripPrefix("/logs/parquet/", http.FileServer(http.Dir(parquet)))}
	server := httptest.NewServer(objects)
	defer server.Close()
	if n := measureO3Parquet(t, ctx, parquet, server.URL, family, false); n != len(family.probes) {
		t.Fatalf("DuckDB verified %d of %d probes", n, len(family.probes))
	}
	traffic := objects.takeTraffic()
	if traffic.body == 0 {
		t.Fatal("DuckDB did not request any Parquet body bytes")
	}
	t.Logf("matched %d full-body queries, Bog range transfer %d bytes, DuckDB body transfer %d bytes",
		len(family.probes), transferred, traffic.body)
}

type liveArchiveFrame struct {
	row store.Row
	at  time.Time
	err error
}

// Each held read overlaps one four-row hot commit. Buffer that commit so
// concurrent search validation cannot delay the SSE reader's timestamps.
const hotRows = 4

func readLiveArchiveTail(t *testing.T, ctx context.Context, stop context.CancelFunc, transport http.RoundTripper, base string) <-chan liveArchiveFrame {
	t.Helper()
	tail, scan := openLiveArchiveTail(t, ctx, stop, transport, base)
	frames, done := make(chan liveArchiveFrame, hotRows), make(chan struct{})
	t.Cleanup(func() {
		stop()
		<-done
	})
	go func() {
		defer close(done)
		defer close(frames)
		defer func() {
			if err := tail.Body.Close(); err != nil {
				t.Error(err)
			}
		}()
		send := func(frame liveArchiveFrame) bool {
			select {
			case frames <- frame:
				return true
			case <-ctx.Done():
				return false
			}
		}
		for scan.Scan() {
			frame := liveArchiveFrame{at: time.Now()}
			data, ok := bytes.CutPrefix(scan.Bytes(), []byte("data: "))
			if !ok {
				send(liveArchiveFrame{err: fmt.Errorf("invalid SSE frame %q", scan.Bytes())})
				return
			}
			frame.err = json.Unmarshal(data, &frame.row)
			if !send(frame) || frame.err != nil {
				return
			}
		}
		if ctx.Err() == nil {
			send(liveArchiveFrame{err: errors.Join(io.EOF, scan.Err())})
		}
	}()
	return frames
}

func requireLiveArchiveFrame(t *testing.T, ctx context.Context, frames <-chan liveArchiveFrame, want store.Row, ack time.Time) time.Duration {
	t.Helper()
	ctx, cancel := context.WithDeadline(ctx, ack.Add(time.Second))
	defer cancel()
	select {
	case frame, ok := <-frames:
		lag := max(0, frame.at.Sub(ack))
		if !ok || frame.err != nil || frame.row != want || lag > time.Second {
			t.Fatalf("tail at ACK+%s: got %+v (%v), want %+v", lag, frame.row, frame.err, want)
		}
		return lag
	case <-ctx.Done():
		t.Fatalf("tail did not return %+v: %v", want, ctx.Err())
		return 0
	}
}

func liveArchiveSSH(probe int, user string) string {
	return fmt.Sprintf("Jan 2 00:00:00 edge sshd[%d]: Accepted password for %s from 192.0.2.8 port 2222 ssh2", probe+42, user)
}

func startArchiveContentionListener(t *testing.T, dir, endpoint string) string {
	t.Helper()
	flag := "-archive-url=" + endpoint + "/logs/test"
	if binary := os.Getenv("BOG_BACKFILL_BINARY"); binary != "" {
		client, _ := startMetricsServer(t, binary, dir, "-ocsf=true", flag)
		return client.base
	}
	return startTraceBackfillListener(t, dir, flag)
}

func withHeldArchiveRead(t *testing.T, ctx context.Context, client *http.Client, objects *searchObjectServer,
	target string, whileHeld func(),
) ([]byte, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	hold := &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
	objects.hold.Store(hold)
	release := sync.OnceFunc(func() { close(hold.release) })
	var got struct {
		body []byte
		at   time.Time
		err  error
	}
	done := make(chan struct{})
	defer func() {
		objects.hold.CompareAndSwap(hold, nil)
		release()
		cancel()
		<-done
	}()
	started := time.Now()
	go func() {
		defer close(done)
		got.body, got.err = liveArchiveRequest(ctx, client, http.MethodGet, target, nil, http.StatusOK)
		got.at = time.Now()
	}()
	select {
	case <-hold.started:
	case <-done:
		t.Fatalf("cold response completed before a required S3 GET: %q (%v)", got.body, got.err)
	case <-ctx.Done():
		t.Fatalf("cold request did not reach S3: %v", ctx.Err())
	}
	whileHeld()
	select {
	case <-done:
		t.Fatalf("cold response completed with a GET on hold: %q (%v)", got.body, got.err)
	default:
	}
	release()
	<-done
	requireCheckpointOK(t, got.err)
	return got.body, got.at.Sub(started)
}

func exerciseHeldArchiveRead(t *testing.T, ctx context.Context, client *http.Client, objects *searchObjectServer,
	base, path string, cold store.Row, hot []store.Row, frames <-chan liveArchiveFrame,
) (response, ingest, search, delivery time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	body, response := withHeldArchiveRead(t, ctx, client, objects, base+path, func() {
		upload := time.Now()
		_, err := liveArchiveRequest(ctx, client, http.MethodPost, base+"/ingest", encodeBackfillBatch(hot), http.StatusNoContent)
		ack := time.Now()
		requireCheckpointOK(t, err)
		ingest = ack.Sub(upload)
		lo, hi := hot[1].TS, hot[0].TS.Add(time.Microsecond)
		bounds := remoteArchiveBounds(lo, hi)
		want := []store.Row{hot[1], hot[2], hot[0], hot[3]}
		raw, err := liveArchiveRequest(ctx, client, http.MethodGet, base+"/query?"+bounds, nil, http.StatusOK)
		requireCheckpointOK(t, err)
		requireRawEventRows(t, bytes.NewReader(raw), want)
		projected, err := liveArchiveRequest(ctx, client, http.MethodGet,
			base+"/events?class_uid=3002&status_id=1&src_endpoint.ip=192.0.2.8&"+bounds, nil, http.StatusOK)
		requireCheckpointOK(t, err)
		requireEventRows(t, bytes.NewReader(projected), want...)
		search = time.Since(ack)
		for _, row := range hot {
			delivery = max(delivery, requireLiveArchiveFrame(t, ctx, frames, row, ack))
		}
		if traffic := objects.takeTraffic(); traffic.requests != 1 || traffic.body != 0 {
			t.Fatalf("hot operations should leave only the held S3 request: %+v", traffic)
		}
	})
	requireRawEventRows(t, bytes.NewReader(body), []store.Row{cold})
	return response, ingest, search, delivery
}

func TestLiveIngestContentionReplaysRecentRowsAcrossCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	owner, handler := eventServer(t, privateDataDir(t), 1<<30)
	// Start from a selected packed generation so the next cutover exercises
	// normal maintenance against the same catalog the query handlers use.
	seed := store.Row{TS: eventEpoch.Add(-time.Hour), Line: "before subscription"}
	if w := eventRequest(t, handler, http.MethodPost, "/ingest", seed); w.Code != http.StatusNoContent {
		t.Fatalf("seed ingest: HTTP %d %q", w.Code, w.Body)
	}
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 1}))
	requireCheckpointOK(t, owner.reclaim(ctx))

	queue, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	s := retainedLive{owner: owner, queue: queue, next: queue.StartOrdinal(), through: queue.StartOrdinal()}
	defer s.Close()
	ingest := func(rows ...store.Row) {
		t.Helper()
		if w := eventRequest(t, handler, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Fatalf("ingest: HTTP %d %q", w.Code, w.Body)
		}
	}
	queued := store.Row{TS: eventEpoch.Add(-time.Hour), Line: strings.Repeat("q", store.MaxBatch-(16<<10))}
	ingest(queued)
	ingest(queued)
	first := eventTestRow(3, "/target")
	second := eventTestRow(2, "/target")
	last := eventTestRow(4, "/target")
	padding := store.Row{TS: queued.TS, Line: strings.Repeat("x", 48<<10)}
	// Include an exact duplicate and reverse time order to distinguish SSE
	// append order from both raw and OCSF query order.
	ingest(first, second, second, padding)
	ingest(last)
	const endOfGap = 8
	checkSearch := func(want ...store.Row) {
		t.Helper()
		raw := eventRequest(t, handler, http.MethodGet, "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:10Z")
		if raw.Code != http.StatusOK {
			t.Fatalf("raw query: HTTP %d %q", raw.Code, raw.Body)
		}
		requireRawEventRows(t, raw.Body, want)
		events := eventRequest(t, handler, http.MethodGet, eventURL)
		if events.Code != http.StatusOK {
			t.Fatalf("OCSF query: HTTP %d %q", events.Code, events.Body)
		}
		requireRawEventRows(t, events.Body, want)
	}
	checkSearch(second, second, first, last)
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: endOfGap}))
	requireCheckpointOK(t, owner.reclaim(ctx))
	checkSearch(second, second, first, last)

	// Model cold reads holding every history capture. A replay of the
	// recent checkpointed rows should make progress independently.
	resource := checkpoint.LiveCaptures
	held, err := owner.budget.Reserve(ctx, resource, owner.budget.Usage().Limit[resource])
	requireCheckpointOK(t, err)
	defer held.Release()
	var dst [1]store.Row
	read := func(want store.Row) {
		t.Helper()
		n, err := s.NextBatch(ctx, dst[:])
		requireCheckpointOK(t, err)
		if n != 1 || dst[0] != want {
			t.Fatalf("ordinal %d: %d rows, exact match %t", s.next, n, dst[0] == want)
		}
		clear(dst[:])
	}
	read(queued)
	read(queued)
	wait, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	started := time.Now()
	var got []store.Row
	n, err := s.VisitLiveBatch(wait, 4, func(row store.Row, _ []byte) (bool, error) {
		if len(got) != 0 {
			return false, nil
		}
		got = append(got, row)
		return true, nil
	})
	stop()
	t.Logf("first checkpointed row with history capture budget held: %s", time.Since(started))
	requireCheckpointOK(t, err)
	if n != 1 || !slices.Equal(got, []store.Row{first}) || s.through != endOfGap {
		t.Fatalf("first replay delivery = %d rows, %v, gap through %d", n, got, s.through)
	}

	// Refill concurrently until both old cache entries are evicted. The
	// refused row remains staged. An unstaged cache miss still uses history.
	const writers, batches = 8, 10
	var refill sync.WaitGroup
	refillErrors := make(chan error, writers)
	refillRows := make(map[store.Row]bool)
	for writer := range writers {
		rows := make([]store.Row, batches)
		payloads := make([][]byte, batches)
		for i := range rows {
			rows[i] = store.Row{TS: eventEpoch.Add(time.Hour), Line: fmt.Sprintf("refill %d/%d", writer, i)}
			refillRows[rows[i]] = true
			payloads[i] = encodePackedJourneyBatch(rows[i : i+1])
		}
		refill.Go(func() {
			for _, payload := range payloads {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/ingest", bytes.NewReader(payload)))
				if w.Code != http.StatusNoContent || w.Body.Len() != 0 {
					refillErrors <- fmt.Errorf("refill ingest: HTTP %d %q", w.Code, w.Body)
					return
				}
			}
		})
	}
	refill.Wait()
	close(refillErrors)
	for err := range refillErrors {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	read(second)
	read(second)
	read(padding)
	blocked, stopBlocked := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stopBlocked()
	if n, err := s.NextBatch(blocked, dst[:]); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("evicted replay returned %d rows, %v while history captures were held", n, err)
	}
	held.Release()
	final := eventTestRow(5, "/target")
	ingest(final)
	checkSearch(second, second, first, last, final)
	read(last)
	for range writers * batches {
		n, err := s.NextBatch(ctx, dst[:])
		requireCheckpointOK(t, err)
		if n != 1 || !refillRows[dst[0]] {
			t.Fatalf("refill delivered %d rows, unexpected or duplicate row %q", n, dst[0].Line)
		}
		delete(refillRows, dst[0])
		clear(dst[:])
	}
	read(final)
	drained, stopDrained := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stopDrained()
	if n, err := s.NextBatch(drained, dst[:]); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tail returned %d extra rows, %v after the last commit", n, err)
	}
	if remaining := owner.budget.Usage().InUse[resource]; remaining != 0 {
		t.Fatalf("replay left %d history captures", remaining)
	}
}
