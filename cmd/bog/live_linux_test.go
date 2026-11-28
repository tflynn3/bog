package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestLiveTailCommand(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, stopBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer stopBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	dir := privateDataDir(t)
	p := startChild(t, binary, dir, addr, "")
	client := newServiceClient(addr)
	client.waitReady(t, p)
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
	if event, data, end := read(), read(), read(); event != "event: ready\n" || data != "data: {}\n" || end != "\n" {
		t.Fatalf("ready frame: %q %q %q", event, data, end)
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
		line := read()
		data, ok := strings.CutPrefix(line, "data: ")
		var got store.Row
		if err := json.Unmarshal([]byte(data), &got); err != nil || !ok || got != row || read() != "\n" {
			t.Fatalf("live row %d: got %q (%v), want %+v", i, line, err, row)
		}
	}
	if err := p.signalAndWait(t, syscall.SIGTERM, 5*time.Second); err != nil {
		t.Fatalf("exit with live stream open: %v\n%s", err, p.logs.String())
	}
	if line, err := reader.ReadString('\n'); !errors.Is(err, io.EOF) || line != "" {
		t.Fatalf("stream ended with %q, %v", line, err)
	}
}
