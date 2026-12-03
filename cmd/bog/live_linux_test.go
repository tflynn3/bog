package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestLiveTailCommand(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, stopBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer stopBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	addr, client := startupTestAddress(t)
	defer client.http.CloseIdleConnections()
	p := startChild(t, binary, privateDataDir(t), addr.String(), "")
	startup, stopStartup := context.WithTimeout(t.Context(), 8*time.Second)
	defer stopStartup()
	waitForCrashTestHealth(t, startup, client, p, addr.Port)
	client.expectResponseContext(t, startup, http.MethodGet, "/ready", "", http.StatusOK)
	stopStartup()
	pageHeader, page := client.expectResponse(t, http.MethodGet, "/", "", http.StatusOK)
	if !strings.HasPrefix(pageHeader.Get("Content-Type"), "text/html") || !strings.Contains(string(page), `src="/ui/live.js"`) {
		t.Fatalf("browser page does not load live module: headers=%v, body=%s", pageHeader, page)
	}
	asset, _ := client.expectResponse(t, http.MethodGet, "/ui/live.js", "", http.StatusOK)
	if !strings.HasPrefix(asset.Get("Content-Type"), "text/javascript") {
		t.Fatalf("browser live module content type: %v", asset)
	}
	seed := `{"ts":"2026-01-01T00:00:00Z","line":"seed"}`
	client.expect(t, http.MethodPost, "/ingest", seed, http.StatusNoContent)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/tail", nil)
	if err != nil {
		t.Fatal(err)
	}
	readyDeadline := time.AfterFunc(2*time.Second, cancel)
	defer readyDeadline.Stop()
	tailClient := *client.http
	tailClient.Timeout = 0
	resp, err := tailClient.Do(req)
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
		if !ok {
			t.Fatalf("expected row data, got %q", line)
		}
		var row store.Row
		if err := json.Unmarshal([]byte(data), &row); err != nil || row.Line == "" {
			t.Fatalf("expected JSON row with original line, got %q (%v)", data, err)
		}
		if end := read(); end != "\n" {
			t.Fatalf("row frame ended with %q", end)
		}
		return row
	}

	// Leave the subscription idle before issuing any post-subscription writes.
	time.Sleep(50 * time.Millisecond)
	newer := `{"ts":"2026-02-02T02:00:00.123456789Z","line":"  <b>raw & 雪</b>\n\t  "}`
	older := `{"ts":"2025-01-01T02:00:00.5+02:00","line":"older"}`
	rejected := `{"ts":"2026-02-01T00:00:00Z","line":"rejected"}` + "\n" + `{"ts":"bad","line":"invalid"}`
	client.expect(t, http.MethodPost, "/ingest", rejected, http.StatusBadRequest)
	client.expect(t, http.MethodPost, "/ingest", newer+"\n"+newer, http.StatusNoContent)
	newerACK := time.Now()
	client.expect(t, http.MethodPost, "/ingest", older, http.StatusNoContent)
	olderACK := time.Now()
	want, err := store.DecodeIngest([]byte(newer + "\n" + newer + "\n" + older))
	if err != nil {
		t.Fatal(err)
	}
	for i, ack := range []time.Time{newerACK, newerACK, olderACK} {
		if got := readRow(); got != want[i] || time.Since(ack) > time.Second {
			t.Fatalf("live row %d: got %+v at %s after ACK, want %+v within one second", i, got, time.Since(ack), want[i])
		}
	}

	const writers = 8
	var batches [writers][]byte
	stamp := time.Date(2026, 2, 2, 2, 0, 1, 0, time.UTC)
	expected := make(map[store.Row]int, writers)
	for i := range batches {
		row := store.Row{
			TS:   stamp.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("Jan  2 00:00:01 edge sshd[42]: Accepted password for tail%d from 192.0.2.8 port 2222 ssh2", i),
		}
		expected[row] = i
		batches[i] = encodeCheckpointBatch(t, []store.Row{row})
	}
	// Seal the four already committed rows and keep appending through the
	// same listener while the replacement is staged.
	const compaction = "/_capacity/compaction?cutoff=4&action="
	observe := func(method, action string) compactionStatus {
		t.Helper()
		_, body := client.expectResponseContext(t, ctx, method, compaction+action, "", http.StatusOK)
		var status compactionStatus
		if err := json.Unmarshal(body, &status); err != nil {
			t.Fatalf("decode compaction %s: %v", action, err)
		}
		return status
	}
	var acks, arrivals [writers]time.Time
	var writes sync.WaitGroup
	defer func() {
		cancel()
		writes.Wait()
	}()
	begin := make(chan struct{})
	firstACK := make(chan struct{}, 1)
	for i, batch := range batches {
		writes.Go(func() {
			select {
			case <-begin:
			case <-ctx.Done():
				return
			}
			ack, err := postLiveTailBatch(ctx, client, batch)
			if err != nil {
				t.Errorf("writer %d: %v", i, err)
				cancel()
				return
			}
			acks[i] = ack
			select {
			case firstACK <- struct{}{}:
			default:
			}
		})
	}
	if status := observe(http.MethodPost, "start"); status.State != "running" || status.CoveredRows != 0 || status.CommittedRows != 4 {
		t.Fatalf("compaction did not start at the committed prefix: %+v", status)
	}
	close(begin)
	select {
	case <-firstACK:
	case <-ctx.Done():
		t.Fatalf("wait for first concurrent ACK: %v", ctx.Err())
	}
	if status := observe(http.MethodGet, "status"); status.State != "running" || status.CommittedRows <= 4 {
		t.Fatalf("no concurrent ACK observed during compaction: %+v", status)
	}
	for range writers {
		row := readRow()
		i, ok := expected[row]
		if !ok || !arrivals[i].IsZero() {
			t.Fatalf("unexpected or duplicate live row: %+v", row)
		}
		arrivals[i] = time.Now()
	}
	writes.Wait()
	for row, i := range expected {
		if acks[i].IsZero() || arrivals[i].Sub(acks[i]) > time.Second {
			t.Errorf("row %+v arrived at %s with ACK at %s, want delivery within one second of ACK", row, arrivals[i], acks[i])
		}
	}
	waitPackedCondition(t, ctx, func() bool {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, header, body).ArchivedRows == 4
	})
	probe := store.Row{TS: stamp.Add(time.Second), Line: "first write after checkpoint publication"}
	ack, err := postLiveTailBatch(ctx, client, encodeCheckpointBatch(t, []store.Row{probe}))
	if err != nil {
		t.Fatal(err)
	}
	if got := readRow(); got != probe || time.Since(ack) > time.Second {
		t.Fatalf("post-checkpoint row: got %+v at %s after ACK, want %+v within one second", got, time.Since(ack), probe)
	}
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("exit with live stream open: %v\n%s", err, p.logs.String())
	}
	if line, err := reader.ReadString('\n'); !errors.Is(err, io.EOF) || line != "" {
		t.Fatalf("stream ended with %q, %v", line, err)
	}
}

func postLiveTailBatch(ctx context.Context, client serviceClient, batch []byte) (time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", bytes.NewReader(batch))
	if err != nil {
		return time.Time{}, err
	}
	resp, err := client.http.Do(req)
	ack := time.Now()
	if err != nil {
		return time.Time{}, err
	}
	body, err := io.ReadAll(resp.Body)
	if err := errors.Join(err, resp.Body.Close()); err != nil || resp.StatusCode != http.StatusNoContent || len(body) != 0 {
		return time.Time{}, fmt.Errorf("POST /ingest: %s %q, read/close error: %v", resp.Status, body, err)
	}
	return ack, nil
}
