package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

const rawLiteralID = "req-6429c0daef0c7e98126b"

func TestRawLiteralPackedHistoryAndRecoveredTail(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	binary := filepath.Join(t.TempDir(), "bog")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	seedBinary := os.Getenv("BOG_RAW_LITERAL_BASELINE")
	if seedBinary == "" {
		seedBinary = binary
	}
	addr, client := startupTestAddress(t)
	t.Cleanup(client.http.CloseIdleConnections)
	dir := privateDataDir(t)
	start := func(binary string) *child {
		t.Helper()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "")
		boot, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, boot, client, p, addr.Port)
		client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
		return p
	}
	status := func(ctx context.Context) checkpointStatus {
		t.Helper()
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, h, body)
	}
	ingest := func(rows []store.Row) {
		t.Helper()
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, rows)), http.StatusNoContent)
	}
	stop := func(p *child, signal syscall.Signal, timeout time.Duration) {
		t.Helper()
		client.http.CloseIdleConnections()
		err := p.signalAndWait(t, signal, timeout)
		if signal == syscall.SIGTERM {
			requireCheckpointOK(t, err)
			return
		}
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("expected SIGKILL exit, got %v: %s", err, p.logs.String())
		}
		if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != signal {
			t.Fatalf("wrong crash exit: %v", exit)
		}
	}

	stamp := packedJourneyStart
	before, end := stamp.Add(-2*time.Second), stamp.Add(time.Second)
	a := store.Row{TS: stamp, Line: "café " + rawLiteralID + " A "}
	b := store.Row{TS: stamp, Line: "café " + rawLiteralID + " B"}
	c := store.Row{TS: stamp, Line: "café " + rawLiteralID + " C"}
	p := start(seedBinary)
	for first := 0; first < 2000; first += 1000 {
		rows := make([]store.Row, 1000)
		for i := range rows {
			row := first + i
			line := fmt.Sprintf("apache request=%04d port=%d GET /status 200 | %s | %s",
				row, 8000+row%32, rawLiteralID[:18], rawLiteralID[10:])
			rows[i] = store.Row{TS: before.Add(time.Duration(row) * time.Millisecond), Line: line}
		}
		ingest(rows)
	}
	ingest([]store.Row{a, b,
		{TS: stamp, Line: "café REQ-" + rawLiteralID[len("req-"):] + " other"},
		{TS: end, Line: "café " + rawLiteralID + " outside"},
	})
	client.expectResponseContext(t, ctx, http.MethodPost, "/_capacity/compaction?cutoff=2004&action=start", "", http.StatusOK)
	publish, cancelPublish := context.WithTimeout(ctx, 20*time.Second)
	waitPackedCondition(t, publish, func() bool {
		s := status(publish)
		return s.Rows == 2004 && s.PackedRows > 0
	})
	cancelPublish()
	stop(p, syscall.SIGTERM, 4*time.Second)

	p = start(binary)
	ingest([]store.Row{c, c})
	stop(p, syscall.SIGKILL, 2*time.Second)
	p = start(binary)
	if s := status(ctx); s.Rows != 2004 || s.PackedRows == 0 {
		t.Fatalf("wanted packed history with a recovered WAL suffix, got %+v", s)
	}

	params := url.Values{
		"start": {before.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)},
		"contains": {rawLiteralID}, "page": {"1"}, "limit": {"1"},
	}
	queryPath := func() string { return "/query?" + params.Encode() }
	expected := []store.Row{a, b, c, c}
	for i, row := range expected {
		h, got := client.expectResponseContext(t, ctx, http.MethodGet, queryPath(), "", http.StatusOK)
		want := encodeCheckpointBatch(t, []store.Row{row})
		if !bytes.Equal(got, want) {
			t.Fatalf("page %d: got %q, want %q", i+1, got, want)
		}
		next := h.Values("Bog-Next-Cursor")
		if i+1 == len(expected) {
			if len(next) != 0 {
				t.Fatalf("terminal page returned cursor %q", next)
			}
			break
		}
		if len(next) != 1 || next[0] == "" {
			t.Fatalf("page %d: invalid next cursor %q", i+1, next)
		}
		params.Del("page")
		params.Set("cursor", next[0])
	}
	// The last input cursor still names the capture after a terminal page.
	client.expectResponseContext(t, ctx, http.MethodDelete, "/query?"+url.Values{"cursor": {params.Get("cursor")}}.Encode(), "", http.StatusNoContent)
	params.Del("cursor")
	params.Set("contains", rawLiteralID+"!")
	_, body := client.expectResponseContext(t, ctx, http.MethodGet, queryPath(), "", http.StatusOK)
	if len(body) != 0 {
		t.Fatalf("literal miss returned %q", body)
	}
	client.expectResponseContext(t, ctx, http.MethodPut, queryPath(), "", http.StatusMethodNotAllowed)
	stop(p, syscall.SIGTERM, 4*time.Second)
}

func TestRawLiteralCommittedWALWork(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	const frames, batchSize = 80, 8
	stamp := packedJourneyStart
	started := time.Now()
	for frame := range frames {
		rows := make([]store.Row, batchSize)
		for i := range rows {
			row := frame*batchSize + i
			rows[i] = store.Row{
				TS:   stamp.Add(time.Duration(row) * time.Millisecond),
				Line: fmt.Sprintf("access host=192.0.2.%d GET /status request=%04d status=200", row%64, row),
			}
		}
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	t.Logf("appended %d committed frames in %s", frames, time.Since(started))
	s.mu.Lock()
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, view.close()) })
	filter := httpapi.PageFilter{Start: stamp, End: stamp.Add(time.Second), Contains: rawLiteralID}
	probes := store.PrepareRetainedByteGramProbes(nil, rawLiteralID)
	considered, candidates := 0, 0
	requireCheckpointOK(t, view.tail.Scan(filter.Start, filter.End, func(f wal.Frame) (bool, error) {
		considered++
		if f.MayContain(probes) {
			candidates++
		}
		return false, nil
	}, nil))
	if considered != frames || candidates != 0 {
		t.Fatalf("considered %d frames and found %d candidates", considered, candidates)
	}
	units := view.tail.SeekWork() + probes.Count() + uint64(frames)*(1+probes.Count())
	work := store.NewQueryWork(ctx, units)
	page, err := view.localPage(ctx, httpapi.PageRequest{Filter: filter, Limit: 2}, nil, work)
	requireCheckpointOK(t, err)
	if len(page.Rows) != 0 || page.More || !errors.Is(work.Charge(1), store.ErrQueryWorkExhausted) {
		t.Fatalf("miss = %+v or left work uncharged", page)
	}
	t.Logf("WAL: %d/%d candidate frames, %d work units", candidates, considered, units)
}
