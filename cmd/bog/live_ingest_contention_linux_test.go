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

func waitLiveArchiveCheckpoint(t *testing.T, ctx context.Context, client *http.Client, base string, rows uint64) {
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
			return
		}
		select {
		case <-deadline.Done():
			t.Fatalf("checkpoint covers %d of %d rows: %v", status.Rows, rows, deadline.Err())
		case <-retry.C:
		}
	}
}

func TestUnorderedCheckpointRemainsDueDuringRawQueries(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	line := strings.Repeat("x", 1<<20)
	for i := range 5 {
		rows := []store.Row{{TS: eventEpoch.Add(-time.Duration(i) * time.Second), Line: line}}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}
	preparing := s.wal.TrackIngestPreparation()
	defer preparing.Close()
	s.wal.ObserveRawQuery()
	var idle idleObservation
	if job := s.nextCompaction(ctx, false, &idle); !job.active || job.cutoff != 3 {
		t.Fatalf("checkpoint job = %+v, want a bounded advance of the first three frames", job)
	}
}

func TestLiveIngestDuringArchiveReads(t *testing.T) {
	if os.Getenv("BOG_LIVE_ARCHIVE_FULL") != "1" {
		t.Skip("set BOG_LIVE_ARCHIVE_FULL=1 to measure the three archive contention workloads")
	}
	for _, tc := range []struct {
		name, filter string
		line         func(int, string) string
	}{
		{"Kubernetes JSON", "", func(i int, hash string) string {
			fields := [...]string{
				fmt.Sprintf(`"us":%d`, i%30001), `"ok":true`, fmt.Sprintf(`"route":"/v2/%s"`, hash),
				fmt.Sprintf(`"retries":%d`, i%7), `"level":"info"`,
			}
			k := i % len(fields)
			return fmt.Sprintf(`{"trace_id":"%s","pod":"api-%d","k%d":{%s}}`, hash, i%128, k, fields[k])
		}},
		{"HTTP access", "", func(i int, hash string) string {
			return fmt.Sprintf(`192.0.2.7 - - [02/Jan/2026:00:00:00 +0000] "GET /v2/%s HTTP/1.1" 200 %d`, hash, i)
		}},
		{"SSH events", "class_uid=3002&status_id=1&user.name=u", func(i int, hash string) string {
			return fmt.Sprintf("Jan 2 00:00:00 edge sshd[%d]: Accepted password for u%s from 192.0.2.8 port 2222 ssh2", i+42, hash)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { exerciseLiveArchiveReads(t, tc.filter, tc.line) })
	}
}

func exerciseLiveArchiveReads(t *testing.T, filter string, line func(int, string) string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	objects, server := startLiveArchiveObjects(t)
	dir := privateDataDir(t)
	base := startTraceBackfillListener(t, dir, "-archive-url", server.URL+"/logs/test")
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 4}}
	defer client.CloseIdleConnections()
	const count = 16_384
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
	waitLiveArchiveCheckpoint(t, ctx, client, base, count)
	pre := duAllocatedBytes(t, dir)
	cutoff := url.QueryEscape(end.Format(time.RFC3339Nano))
	data, err := liveArchiveRequest(ctx, client, http.MethodPost, base+"/archive/offload?before="+cutoff, nil, http.StatusOK)
	requireCheckpointOK(t, err)
	var receipt history.ArchiveReceipt
	requireCheckpointOK(t, json.Unmarshal(data, &receipt))
	if receipt != (history.ArchiveReceipt{NewRows: count, ArchivedRows: count}) {
		t.Fatalf("offload receipt = %+v, want %d archived rows", receipt, count)
	}
	var objectBytes uint64
	objects.mu.Lock()
	for _, data := range objects.objects {
		objectBytes += uint64(len(data))
	}
	objects.mu.Unlock()
	if objectBytes == 0 {
		t.Fatal("no archived objects")
	}
	objects.bytes.Store(0)

	tailCtx, stopTail := context.WithCancel(ctx)
	defer stopTail()
	frames := readLiveArchiveTail(t, tailCtx, stopTail, client.Transport, base)
	bounds := "start=" + url.QueryEscape(start.Format(time.RFC3339Nano)) + "&end=" + cutoff
	const probes = 20
	var response, ingest, search, delivery [probes]time.Duration
	for k := range probes {
		i := 128 + 736*k
		path := "/query?contains=" + hashes[i][8:24] + "&" + bounds
		if filter != "" {
			path = "/events?" + filter + hashes[i] + "&" + bounds
		}
		hot := store.Row{TS: end.Add(time.Duration(k) * time.Second), Line: fmt.Sprintf("hot-%d", k)}
		response[k], ingest[k], search[k], delivery[k] = exerciseHeldArchiveRead(t, ctx, client, objects, base, path, rows[i], hot, frames)
	}
	waitLiveArchiveCheckpoint(t, ctx, client, base, count+probes)
	// Read a terminal marker to catch a duplicate of the final hot row
	// and to exercise the original subscriber across checkpoint selection.
	marker := store.Row{TS: end.Add(24 * time.Hour), Line: "after checkpoint"}
	_, err = liveArchiveRequest(ctx, client, http.MethodPost, base+"/ingest", encodeBackfillBatch([]store.Row{marker}), http.StatusNoContent)
	requireCheckpointOK(t, err)
	requireLiveArchiveFrame(t, ctx, frames, marker, time.Now())
	local := duAllocatedBytes(t, dir)
	p95 := backfillP95(response[:])
	t.Logf("%d held reads; full response p95 %s, hot receipt p95 %s, ACK to exact raw p95 %s, ACK to SSE p95 %s; S3 transfer %d bytes, pre-offload local %d bytes, local %d bytes, combined %d bytes",
		probes, p95, backfillP95(ingest[:]), backfillP95(search[:]), backfillP95(delivery[:]), objects.bytes.Load(), pre, local, local+objectBytes)
	if p95 >= time.Second {
		t.Fatalf("cold response p95 = %s, want under one second", p95)
	}
	if local >= pre || objects.bytes.Load() == 0 {
		t.Fatalf("archive did not reclaim local allocation or serve required ranges")
	}
}

type liveArchiveFrame struct {
	row store.Row
	at  time.Time
	err error
}

func readLiveArchiveTail(t *testing.T, ctx context.Context, stop context.CancelFunc, transport http.RoundTripper, base string) <-chan liveArchiveFrame {
	t.Helper()
	tail, scan := openLiveArchiveTail(t, ctx, stop, transport, base)
	frames, done := make(chan liveArchiveFrame, 1), make(chan struct{})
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

func exerciseHeldArchiveRead(t *testing.T, ctx context.Context, client *http.Client, objects *searchObjectServer,
	base, path string, cold, hot store.Row, frames <-chan liveArchiveFrame,
) (response, ingest, search, delivery time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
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
		release()
		cancel()
		<-done
	}()
	started := time.Now()
	go func() {
		defer close(done)
		got.body, got.err = liveArchiveRequest(ctx, client, http.MethodGet, base+path, nil, http.StatusOK)
		got.at = time.Now()
	}()
	select {
	case <-hold.started:
	case <-done:
		t.Fatalf("cold response completed before a required S3 GET: %q (%v)", got.body, got.err)
	case <-ctx.Done():
		t.Fatalf("cold request did not reach S3: %v", ctx.Err())
	}
	hotCtx, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	upload := time.Now()
	_, err := liveArchiveRequest(hotCtx, client, http.MethodPost, base+"/ingest", encodeBackfillBatch([]store.Row{hot}), http.StatusNoContent)
	ack := time.Now()
	requireCheckpointOK(t, err)
	lo, hi := hot.TS.Format(time.RFC3339Nano), hot.TS.Add(time.Microsecond).Format(time.RFC3339Nano)
	body, err := liveArchiveRequest(hotCtx, client, http.MethodGet, base+"/query?start="+url.QueryEscape(lo)+"&end="+url.QueryEscape(hi), nil, http.StatusOK)
	searched := time.Now()
	requireCheckpointOK(t, err)
	requireRawEventRows(t, bytes.NewReader(body), []store.Row{hot})
	delivery = requireLiveArchiveFrame(t, hotCtx, frames, hot, ack)
	release()
	<-done
	requireCheckpointOK(t, got.err)
	if got.at.Before(ack) {
		t.Fatal("cold response completed before the hot receipt")
	}
	requireRawEventRows(t, bytes.NewReader(got.body), []store.Row{cold})
	if strings.HasPrefix(path, "/events?") {
		var projected struct {
			Event struct {
				Class  int `json:"class_uid"`
				Status int `json:"status_id"`
				User   struct{ Name string }
				Source struct{ IP string } `json:"src_endpoint"`
			}
		}
		requireCheckpointOK(t, json.Unmarshal(got.body, &projected))
		_, user, _ := strings.Cut(cold.Line, " for ")
		user, _, _ = strings.Cut(user, " from ")
		if event := projected.Event; event.Class != 3002 || event.Status != 1 || event.User.Name != user || event.Source.IP != "192.0.2.8" {
			t.Fatalf("invalid projection %s", got.body)
		}
	}
	return got.at.Sub(started), ack.Sub(upload), searched.Sub(ack), delivery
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
