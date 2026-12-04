package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestStandaloneTailResumesAfterSocketPause(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	client, child := startMetricsServer(t, buildVolumeTestBinary(t), privateDataDir(t), "-ocsf=true")
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	dialer := new(net.Dialer)
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if err := conn.(*net.TCPConn).SetReadBuffer(64 << 10); err != nil {
			return nil, errors.Join(err, conn.Close())
		}
		return conn, nil
	}}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/tail", nil)
	requireCheckpointOK(t, err)
	resp, err := (&http.Client{Transport: transport}).Do(req)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, resp.Body.Close()) }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tail status: %s", resp.Status)
	}
	reader := bufio.NewReaderSize(resp.Body, 64<<10)
	for _, want := range []string{"event: ready\n", "\n"} {
		line, err := reader.ReadString('\n')
		requireCheckpointOK(t, err)
		if line != want {
			t.Fatalf("tail ready frame: got %q, want %q", line, want)
		}
	}

	// Stop reading with a small TCP window while enough data is committed
	// to fill both the socket and the decoded queue. Resume before the
	// stalled subscriber should be evicted, then verify the entire stream.
	const batchRows, batches = 1000, 6
	rows := make([]store.Row, batchRows*batches)
	padding := strings.Repeat("mixed \"append\" \\ 雪", 143)
	for i := range rows {
		rows[i] = store.Row{TS: packedJourneyStart.Add(-time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("%s row=%d", padding, i)}
	}
	rows[0].Line = "Jan 02 00:00:00 edge sshd[42]: Accepted password for witness0 from 192.0.2.10 port 2222 ssh2"
	upload := func(batch []store.Row) {
		t.Helper()
		_, body := client.expectResponseContext(t, ctx, http.MethodPost, "/ingest",
			string(encodePackedJourneyBatch(batch)), http.StatusNoContent)
		if len(body) != 0 {
			t.Fatalf("ingest returned a nonempty 204: %q", body)
		}
	}
	upload(rows[:batchRows])
	resume := time.Now().Add(2350 * time.Millisecond)
	for b := 1; b < batches; b++ {
		upload(rows[b*batchRows : (b+1)*batchRows])
	}
	probe := func(route string, want store.Row, fields url.Values) []byte {
		t.Helper()
		fields.Set("start", want.TS.Format(time.RFC3339Nano))
		fields.Set("end", want.TS.Add(time.Microsecond).Format(time.RFC3339Nano))
		fields.Set("limit", "2")
		_, body := client.expectResponseContext(t, ctx, http.MethodGet, route+"?"+fields.Encode(), "", http.StatusOK)
		var got store.Row
		dec := json.NewDecoder(bytes.NewReader(body))
		requireCheckpointOK(t, dec.Decode(&got))
		if got != want || dec.Decode(new(json.RawMessage)) != io.EOF {
			t.Fatalf("%s did not return one exact row during the pause", route)
		}
		return body
	}
	probe("/query", rows[1], url.Values{})
	body := probe("/events", rows[0], url.Values{
		"class_uid": {"3002"}, "user.name": {"witness0"}, "status_id": {"1"},
	})
	var projected struct {
		Event struct {
			Class  int               `json:"class_uid"`
			Status int               `json:"status_id"`
			User   map[string]string `json:"user"`
		} `json:"event"`
	}
	requireCheckpointOK(t, json.Unmarshal(body, &projected))
	if got := projected.Event; got.Class != 3002 || got.Status != 1 || got.User["name"] != "witness0" {
		t.Fatalf("incorrect SSH projection during the pause: %+v", got)
	}
	// Keep the reader paused across automatic checkpoint selection. Its
	// overflow must still replay exactly, and must not hold packing open.
	checkpointCtx, stopCheckpoint := context.WithDeadline(ctx, resume.Add(750*time.Millisecond))
	defer stopCheckpoint()
	if covered := waitForCrashCheckpoint(t, checkpointCtx, client, child, uint64(len(rows))); covered != uint64(len(rows)) {
		t.Fatalf("checkpoint covered %d rows during the pause, want %d", covered, len(rows))
	}
	stopCheckpoint()
	time.Sleep(time.Until(resume))
	witness := store.Row{TS: packedJourneyStart, Line: "tail after socket pause"}
	upload([]store.Row{witness})
	ack := time.Now()
	for i, want := range append(rows, witness) {
		got, err := readLiveReplayRow(reader)
		if err != nil || got != want {
			t.Fatalf("tail first missing or different row at ordinal %d (received %d line bytes): %v", i, len(got.Line), err)
		}
	}
	if lag := time.Since(ack); lag > time.Second {
		t.Fatalf("new tail row arrived %s after the complete 204", lag)
	}
}

func TestLiveTailCommand(t *testing.T) {
	buildCtx, stopBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer stopBuild()
	binary := buildPackedBog(t, buildCtx, "../..")
	stopBuild()
	// Use the listener's compaction control to observe writes during sealing.
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	addr, client := startupTestAddress(t)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, privateDataDir(t), addr.String(), "")
	client.waitReady(t, p)
	pageHeader, page := client.expectResponse(t, http.MethodGet, "/", "", http.StatusOK)
	if !strings.HasPrefix(pageHeader.Get("Content-Type"), "text/html") || !strings.Contains(string(page), `src="/ui/live.js"`) {
		t.Fatalf("browser page does not load live module: headers=%v, body=%s", pageHeader, page)
	}
	asset, _ := client.expectResponse(t, http.MethodGet, "/ui/live.js", "", http.StatusOK)
	if !strings.HasPrefix(asset.Get("Content-Type"), "text/javascript") {
		t.Fatalf("browser live module content type: %v", asset)
	}
	const seedRows = 500
	seed := make([]store.Row, seedRows)
	for i := range seed {
		seed[i] = archiveFixtureRow(i, false, i < 2)
	}
	client.expect(t, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(seed)), http.StatusNoContent)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	liveSealControl(t, ctx, client, http.MethodPost, "start", seedRows)
	oldest := waitLiveArchive(t, ctx, client, seedRows)

	readyDeadline := time.AfterFunc(2*time.Second, cancel)
	defer readyDeadline.Stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/tail", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("live response: status=%d headers=%v", resp.StatusCode, resp.Header)
	}
	reader := bufio.NewReader(resp.Body)
	read := func() string {
		t.Helper()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return line
	}
	for _, want := range []string{"event: ready\n", "\n"} {
		if got := read(); got != want {
			t.Fatalf("live ready: got %q, want %q", got, want)
		}
	}
	if !readyDeadline.Stop() {
		t.Fatal("tail readiness exceeded two seconds")
	}
	readRow := func() store.Row {
		t.Helper()
		line, end := read(), read()
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok || end != "\n" {
			t.Fatalf("live row framing: %q %q", line, end)
		}
		var row store.Row
		if err := json.Unmarshal([]byte(data), &row); err != nil || row.TS.IsZero() || row.Line == "" {
			t.Fatalf("invalid live row frame: %q (%v)", data, err)
		}
		return row
	}
	newer := `{"ts":"2026-02-02T02:00:00.123456789Z","line":"  <b>raw & 雪</b>\n\t  "}`
	older := `{"ts":"2025-01-01T02:00:00.5+02:00","line":"older"}`
	rejected := `{"ts":"2026-02-01T00:00:00Z","line":"rejected"}` + "\n" + `{"ts":"bad","line":"invalid"}`
	client.expect(t, http.MethodPost, "/ingest", rejected, http.StatusBadRequest)
	client.expect(t, http.MethodPost, "/ingest", newer+"\n"+newer, http.StatusNoContent)
	client.expect(t, http.MethodPost, "/ingest", older, http.StatusNoContent)
	want, err := store.DecodeIngest([]byte(newer + "\n" + newer + "\n" + older))
	if err != nil {
		t.Fatal(err)
	}
	for i, row := range want {
		if got := readRow(); got != row {
			t.Fatalf("live row %d: got %+v, want %+v", i, got, row)
		}
	}
	testLiveTailDuringSeal(t, ctx, client, seedRows+len(want), readRow, oldest, seed[:2])
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("exit with live stream open: %v\n%s", err, p.logs.String())
	}
	if line, err := reader.ReadString('\n'); !errors.Is(err, io.EOF) || line != "" {
		t.Fatalf("stream ended with %q, %v", line, err)
	}
}

func liveSealControl(t *testing.T, ctx context.Context, client serviceClient, method, action string, cutoff int) compactionStatus {
	t.Helper()
	path := "/_capacity/compaction?action=" + action + "&cutoff=" + strconv.Itoa(cutoff)
	_, body := client.expectResponseContext(t, ctx, method, path, "", http.StatusOK)
	var status compactionStatus
	requireCheckpointOK(t, json.Unmarshal(body, &status))
	return status
}

func waitLiveArchive(t *testing.T, ctx context.Context, client serviceClient, cutoff int) checkpointStatus {
	t.Helper()
	var status checkpointStatus
	waitPackedCondition(t, ctx, func() bool {
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		status = decodeCheckpointStatus(t, h, body)
		return status.ArchivedRows == uint64(cutoff) && status.ArchiveCount > 0
	})
	return status
}

func testLiveTailDuringSeal(t *testing.T, ctx context.Context, client serviceClient, cutoff int, readRow func() store.Row, oldest checkpointStatus, old []store.Row) {
	t.Helper()
	const writers, batchRows = 8, 16
	var rows [writers * batchRows]store.Row
	var payloads [writers][]byte
	for i := range rows {
		rows[i] = archiveFixtureRow(cutoff+i, false, false)
	}
	for i := range payloads {
		first := i * batchRows
		rows[first].Line = eventTestRow(i, liveWitnessPath(i)).Line
		payloads[i] = encodePackedJourneyBatch(rows[i*batchRows : (i+1)*batchRows])
	}
	checkEvents := func(ctx context.Context, newer []store.Row) {
		t.Helper()
		for i, row := range old {
			params, _ := archiveEventProbe(i)
			params.Set("start", packedJourneyStart.Format(time.RFC3339))
			params.Set("end", packedJourneyStart.Add(24*time.Hour).Format(time.RFC3339))
			want := []store.Row{row}
			if len(newer) != 0 {
				want = append(want, newer[i])
			}
			_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+params.Encode(), "", http.StatusOK)
			requireEventRows(t, bytes.NewReader(body), want...)
		}
	}
	if status := liveSealControl(t, ctx, client, http.MethodPost, "start", cutoff); status.State != "running" || status.CommittedRows != uint64(cutoff) {
		t.Fatalf("could not start sealing at row %d: %+v", cutoff, status)
	}

	var group sync.WaitGroup
	var acks [writers]time.Time
	acknowledged := make(chan int, writers)
	ingestCtx, stopIngest := context.WithCancel(ctx)
	defer func() {
		stopIngest()
		group.Wait()
	}()
	for i, payload := range payloads {
		group.Go(func() {
			req, err := http.NewRequestWithContext(ingestCtx, http.MethodPost, client.base+"/ingest", bytes.NewReader(payload))
			if err != nil {
				t.Errorf("build ingest request %d: %v", i, err)
				return
			}
			res, err := client.http.Do(req)
			ack := time.Now()
			if err != nil {
				t.Errorf("send ingest request %d: %v", i, err)
				return
			}
			body, err := io.ReadAll(res.Body)
			if err := errors.Join(err, res.Body.Close()); err != nil || res.StatusCode != http.StatusNoContent || len(body) != 0 {
				t.Errorf("ingest request %d: %s %q (%v)", i, res.Status, body, err)
				return
			}
			acks[i] = ack
			acknowledged <- i
		})
	}
	var arrivals [len(rows)]time.Time
	previous := -1
	for count := range rows {
		row := readRow()
		at := time.Now()
		i := int(row.TS.Sub(rows[0].TS) / time.Millisecond)
		if i < 0 || i >= len(rows) || row != rows[i] || !arrivals[i].IsZero() {
			t.Fatalf("unexpected or duplicate row during sealing: %+v", row)
		}
		offset := count % batchRows
		if i%batchRows != offset || (offset != 0 && i != previous+1) {
			t.Fatalf("row %d followed row %d at stream position %d, want whole batches in publication order", i, previous, count)
		}
		previous = i
		arrivals[i] = at
		if count == 0 {
			select {
			case writer := <-acknowledged:
				checkLiveSearchWitness(t, ctx, client, rows[writer*batchRows], writer, acks[writer])
			case <-ctx.Done():
				t.Fatalf("waiting for concurrent ingest ACK: %v", ctx.Err())
			}
			if status := liveSealControl(t, ctx, client, http.MethodGet, "status", cutoff); status.State != "running" || status.CommittedRows <= uint64(cutoff) {
				t.Fatalf("first concurrent live row did not arrive during sealing: %+v", status)
			}
			checkEvents(ctx, nil)
		}
	}
	group.Wait()
	var maxLag time.Duration
	for i, at := range arrivals {
		ack := acks[i/batchRows]
		maxLag = max(maxLag, at.Sub(ack))
		if ack.IsZero() || at.After(ack.Add(time.Second)) {
			t.Errorf("live row %d arrived at %v with ACK at %v, want delivery within one second of ACK", i, at, ack)
		}
	}
	t.Logf("tail maximum delivery lag after acknowledgement during sealing: %s", maxLag)
	rolled := waitLiveArchive(t, ctx, client, cutoff)
	if rolled.ArchiveCount <= oldest.ArchiveCount || rolled.OldestArchiveID != oldest.OldestArchiveID {
		t.Fatalf("sealing did not extend the archive catalog: before %+v, after %+v", oldest, rolled)
	}
	first := cutoff + len(rows)
	first += first % 2 // The fixture alternates SSH and audit, starting with SSH.
	newer := []store.Row{archiveFixtureRow(first, false, true), archiveFixtureRow(first+1, false, true)}
	client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(newer)), http.StatusNoContent)
	deadline := time.Now().Add(time.Second)
	for _, row := range newer {
		if got := readRow(); got != row || time.Now().After(deadline) {
			t.Fatalf("live row after sealing = %+v, want %+v within one second of ACK", got, row)
		}
	}
	searchCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	checkEvents(searchCtx, newer)
}

func liveWitnessPath(writer int) string {
	return fmt.Sprintf("/live-witness-%02d", writer)
}

func checkLiveSearchWitness(t *testing.T, ctx context.Context, client serviceClient, row store.Row, writer int, ack time.Time) {
	t.Helper()
	ctx, cancel := context.WithDeadline(ctx, ack.Add(time.Second))
	defer cancel()
	path := liveWitnessPath(writer)
	params := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339)},
		"end":   {packedJourneyStart.Add(24 * time.Hour).Format(time.RFC3339)},
		"limit": {"10"},
	}
	params.Set("contains", " "+path+" HTTP/1.1")
	_, raw := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
	rawAt := time.Now()
	requireRawEventRows(t, bytes.NewReader(raw), []store.Row{row})

	params.Del("contains")
	params.Set("class_uid", "4002")
	params.Set("http_request.url.path", path)
	_, events := client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+params.Encode(), "", http.StatusOK)
	eventAt := time.Now()
	requireEventRows(t, bytes.NewReader(events), row)
	t.Logf("first acknowledged backfill witness visible on raw in %s and OCSF in %s", rawAt.Sub(ack), eventAt.Sub(ack))
}
