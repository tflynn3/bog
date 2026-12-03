package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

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
		seed[i] = archiveFixtureRow(i, false, false)
	}
	client.expect(t, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(seed)), http.StatusNoContent)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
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
	if event, data, end := read(), read(), read(); event != "event: ready\n" || data != "data:\n" || end != "\n" {
		t.Fatalf("ready frame: %q %q %q", event, data, end)
	}
	if !readyDeadline.Stop() {
		t.Fatal("tail readiness exceeded two seconds")
	}
	readRow := func() store.Row {
		t.Helper()
		line := read()
		data, ok := strings.CutPrefix(line, "data: ")
		var row store.Row
		if err := json.Unmarshal([]byte(data), &row); err != nil || !ok || row.TS.IsZero() || row.Line == "" || read() != "\n" {
			t.Fatalf("invalid live row frame: %q (%v)", line, err)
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
	testLiveTailDuringSeal(t, ctx, client, seedRows+len(want), readRow)
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("exit with live stream open: %v\n%s", err, p.logs.String())
	}
	if line, err := reader.ReadString('\n'); !errors.Is(err, io.EOF) || line != "" {
		t.Fatalf("stream ended with %q, %v", line, err)
	}
}

func testLiveTailDuringSeal(t *testing.T, ctx context.Context, client serviceClient, cutoff int, readRow func() store.Row) {
	t.Helper()
	const writers, batchRows = 8, 16
	var rows [writers * batchRows]store.Row
	var payloads [writers][]byte
	for i := range rows {
		rows[i] = archiveFixtureRow(cutoff+i, false, false)
	}
	for i := range payloads {
		payloads[i] = encodePackedJourneyBatch(rows[i*batchRows : (i+1)*batchRows])
	}
	control := func(method, action string) compactionStatus {
		t.Helper()
		path := "/_capacity/compaction?action=" + action + "&cutoff=" + strconv.Itoa(cutoff)
		_, body := client.expectResponseContext(t, ctx, method, path, "", http.StatusOK)
		var status compactionStatus
		requireCheckpointOK(t, json.Unmarshal(body, &status))
		return status
	}
	if status := control(http.MethodPost, "start"); status.State != "running" || status.CommittedRows != uint64(cutoff) {
		t.Fatalf("could not start sealing at row %d: %+v", cutoff, status)
	}

	var group sync.WaitGroup
	var acks [writers]time.Time
	var firstACK sync.Once
	acknowledged := make(chan struct{})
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
			firstACK.Do(func() { close(acknowledged) })
		})
	}
	var arrivals [len(rows)]time.Time
	var next [writers]int
	for count := range rows {
		row := readRow()
		at := time.Now()
		i := int(row.TS.Sub(rows[0].TS) / time.Millisecond)
		if i < 0 || i >= len(rows) || row != rows[i] {
			t.Fatalf("unexpected row during sealing: %+v", row)
		}
		writer := i / batchRows
		if i%batchRows != next[writer] {
			t.Fatalf("ingest request %d row %d arrived at position %d", writer, i%batchRows, next[writer])
		}
		next[writer]++
		arrivals[i] = at
		if count == 0 {
			select {
			case <-acknowledged:
			case <-ctx.Done():
				t.Fatalf("waiting for concurrent ingest ACK: %v", ctx.Err())
			}
			if status := control(http.MethodGet, "status"); status.State != "running" || status.CommittedRows <= uint64(cutoff) {
				t.Fatalf("first concurrent live row did not arrive during sealing: %+v", status)
			}
		}
	}
	group.Wait()
	for i, at := range arrivals {
		ack := acks[i/batchRows]
		if ack.IsZero() || at.After(ack.Add(time.Second)) {
			t.Errorf("live row %d arrived at %v with ACK at %v, want delivery within one second of ACK", i, at, ack)
		}
	}
	waitPackedCondition(t, ctx, func() bool {
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		status := decodeCheckpointStatus(t, h, body)
		return status.ArchivedRows == uint64(cutoff) && status.ArchiveCount > 0
	})
	last := archiveFixtureRow(cutoff+len(rows), false, false)
	client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch([]store.Row{last})), http.StatusNoContent)
	deadline := time.Now().Add(time.Second)
	if got := readRow(); got != last || time.Now().After(deadline) {
		t.Fatalf("live row after sealing = %+v, want %+v within one second of ACK", got, last)
	}
}
