package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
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
