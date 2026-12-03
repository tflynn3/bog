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
	"net/http/httptrace"
	"net/url"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
	"bog/verify/listener"
)

// testAcknowledgedBatchCrash exercises the frozen bog/0.1/O1/J1 fixture
// through the built binary, including startup and shutdown after WAL replay.
func testAcknowledgedBatchCrash(t *testing.T, binary string) {
	t.Helper()
	dir := privateDataDir(t)
	probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().(*net.TCPAddr)
	if err := probe.Close(); err != nil {
		t.Fatalf("release loopback port: %v", err)
	}
	client := newServiceClient(addr.String())
	client.http.Timeout = 3 * time.Second
	client.http.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	start := func() *child {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		p := startChild(t, binary, dir, addr.String(), "")
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	p := start()
	const (
		a        = `{"ts":"2025-01-01T05:30:01.123456789+05:30","line":" café \"quoted\"\npath\\tail "}` + "\n"
		boot     = `{"ts":"2025-01-01T00:00:00Z","line":"boot"}` + "\n"
		rejected = `{"ts":"2025-01-01T00:00:00Z","line":"rejected"}` + "\n"
		invalid  = `{"ts":"bad","line":"invalid"}` + "\n"
	)
	for _, batch := range []struct {
		body string
		code int
	}{
		{a, http.StatusNoContent},
		{rejected + invalid, http.StatusBadRequest},
		{boot + a, http.StatusNoContent},
	} {
		client.expect(t, http.MethodPost, "/ingest", batch.body, batch.code)
	}
	killCrashTestChild(t, p)

	restarted := start()
	headers, body := client.expectResponse(t, http.MethodGet,
		"/query?start=2025-01-01T00:00:00Z&end=2025-01-02T00:00:00Z&limit=10", "", http.StatusOK)
	if got := headers.Get("Content-Type"); got != "application/x-ndjson" {
		t.Fatalf("query Content-Type = %q, want application/x-ndjson", got)
	}
	type row struct {
		TS   string `json:"ts"`
		Line string `json:"line"`
	}
	duplicate := row{TS: "2025-01-01T00:00:01.123456789Z", Line: " café \"quoted\"\npath\\tail "}
	want := []row{{TS: "2025-01-01T00:00:00Z", Line: "boot"}, duplicate, duplicate}
	var got []row
	lines := bufio.NewScanner(bytes.NewReader(body))
	for lines.Scan() {
		var record row
		if err := json.Unmarshal(lines.Bytes(), &record); err != nil {
			t.Fatalf("decode query row %d: %v", len(got)+1, err)
		}
		got = append(got, record)
	}
	if err := lines.Err(); err != nil {
		t.Fatalf("scan NDJSON: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("query after SIGKILL = %#v, want %#v", got, want)
	}
	if err := restarted.signalAndWait(t, syscall.SIGTERM, 35*time.Second); err != nil {
		t.Fatalf("shutdown after restart: %v: %s", err, restarted.logs.String())
	}
}

const (
	crashSeedBatches = 96
	crashBatchRows   = 1000
	crashWriters     = 32
	crashNewBatch    = 608
)

var crashEpoch = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func TestAcknowledgedBatchesAcrossCheckpointCrash(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().(*net.TCPAddr)
	if err := probe.Close(); err != nil {
		t.Fatalf("release loopback port: %v", err)
	}
	dir := privateDataDir(t)
	client := newServiceClient(addr.String())
	client.http = &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: crashWriters + 1},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	t.Cleanup(client.http.CloseIdleConnections)
	start := func(timeout time.Duration) *child {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		p := startChild(t, binary, dir, addr.String(), "", "-ocsf=true")
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	p := start(5 * time.Second)
	var ledger [crashNewBatch]crashReceipt
	seedCtx, cancelSeed := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelSeed()
	for batch := range crashSeedBatches {
		ledger[batch] = sendCrashBatch(seedCtx, client, batch)
		if receipt := ledger[batch]; !receipt.acknowledged() {
			t.Fatalf("seed batch %d: %+v", batch, receipt)
		}
	}
	waitForCrashCheckpoint(t, seedCtx, client, p, crashSeedBatches*crashBatchRows)
	cancelSeed()

	intakeCtx, cancelIntake := context.WithTimeout(t.Context(), 25*time.Second)
	var writers sync.WaitGroup
	defer func() {
		cancelIntake()
		writers.Wait()
	}()
	stop := make(chan struct{})
	buffered, readBuffered := make(chan struct{}), make(chan struct{})
	begin := make(chan struct{})
	var active atomic.Int32
	for writer := range crashWriters {
		writers.Go(func() {
			<-begin
			for batch := crashSeedBatches + writer; batch < crashNewBatch; batch += crashWriters {
				select {
				case <-stop:
					return
				case <-intakeCtx.Done():
					return
				default:
				}
				ctx := intakeCtx
				if batch == crashSeedBatches {
					// Hold an HTTP reply in the read buffer until after reaping the
					// server. The ledger must still include the complete receipt.
					ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
						GotFirstResponseByte: func() {
							close(buffered)
							select {
							case <-readBuffered:
							case <-intakeCtx.Done():
							}
						},
					})
				} else {
					active.Add(1)
				}
				receipt := sendCrashBatch(ctx, client, batch)
				ledger[batch] = receipt
				if batch != crashSeedBatches {
					active.Add(-1)
				}
				if !receipt.acknowledged() {
					return
				}
			}
		})
	}
	advanceCtx, cancelAdvance := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelAdvance()
	close(begin)
	rows := waitForCrashCheckpoint(t, advanceCtx, client, p, crashSeedBatches*crashBatchRows+1)
	select {
	case <-buffered:
	case <-advanceCtx.Done():
		t.Fatal("did not buffer an ingest receipt before SIGKILL")
	}
	close(stop)
	if active.Load() == 0 {
		t.Fatal("checkpoint advanced after concurrent intake drained")
	}
	killCrashTestChild(t, p)
	close(readBuffered)
	writers.Wait()
	cancelIntake()
	if !ledger[crashSeedBatches].acknowledged() {
		t.Fatalf("buffered receipt after SIGKILL: %+v", ledger[crashSeedBatches])
	}

	restarted := start(10 * time.Second)
	counts := walkCrashRows(t, client)
	var acknowledged, interrupted, unsent int
	for batch, receipt := range ledger {
		got := counts[batch]
		switch {
		case receipt.acknowledged():
			acknowledged++
			if got != crashBatchRows {
				t.Errorf("acknowledged batch %d recovered %d of %d rows", batch, got, crashBatchRows)
			}
		case !receipt.sent:
			unsent++
			if got != 0 {
				t.Errorf("unsent batch %d recovered %d rows", batch, got)
			}
			if receipt.err != nil && !receipt.attempted {
				t.Errorf("prepare batch %d: %v", batch, receipt.err)
			}
		case receipt.status != 0:
			t.Errorf("batch %d returned HTTP %d (%s): %v", batch, receipt.status, receipt.body, receipt.err)
		default:
			interrupted++
			if got != 0 && got != crashBatchRows {
				t.Errorf("interrupted batch %d recovered %d of %d rows", batch, got, crashBatchRows)
			}
		}
	}
	if acknowledged <= crashSeedBatches || unsent == 0 {
		t.Errorf("expected live acknowledgments and unsent batches, got %d acknowledged, %d interrupted, %d unsent", acknowledged, interrupted, unsent)
	}
	t.Logf("checkpoint advanced to %d rows with %d acknowledged, %d interrupted, and %d unsent batches", rows, acknowledged, interrupted, unsent)

	appendCtx, cancelAppend := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelAppend()
	if receipt := sendCrashBatch(appendCtx, client, crashNewBatch); !receipt.acknowledged() {
		t.Fatalf("append batch %d after restart: %+v", crashNewBatch, receipt)
	}
	from := crashNewBatch * crashBatchRows
	for _, day := range []time.Time{crashEpoch.AddDate(0, 0, -1), crashEpoch} {
		bounds := url.Values{
			"start": {day.Add(time.Duration(from) * time.Microsecond).Format(time.RFC3339Nano)},
			"end":   {day.Add(time.Duration(from+crashBatchRows) * time.Microsecond).Format(time.RFC3339Nano)},
			"limit": {strconv.Itoa(crashBatchRows)},
		}
		_, body := client.expectResponseContext(t, appendCtx, http.MethodGet, "/query?"+bounds.Encode(), "", http.StatusOK)
		got, err := store.Decode(body)
		if err != nil {
			t.Fatalf("decode new batch: %v", err)
		}
		var want []store.Row
		for i := from; i < from+crashBatchRows; i++ {
			row := crashRow(i)
			if row.TS.Before(crashEpoch) == day.Before(crashEpoch) {
				want = append(want, row)
			}
		}
		if !slices.EqualFunc(got, want, func(got, want store.Row) bool {
			return got.TS.Equal(want.TS) && got.Line == want.Line
		}) {
			t.Fatalf("new batch %d on %s differs from fixture (got %d rows, want %d)", crashNewBatch, day, len(got), len(want))
		}
	}
	restarted.stop(t)
}

type crashReceipt struct {
	attempted bool
	sent      bool
	status    int
	body      []byte
	err       error
}

func (r crashReceipt) acknowledged() bool {
	return r.status == http.StatusNoContent && len(r.body) == 0 && r.err == nil
}

func sendCrashBatch(ctx context.Context, client serviceClient, batch int) crashReceipt {
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	for i := batch * crashBatchRows; i < (batch+1)*crashBatchRows; i++ {
		if err := encoder.Encode(crashRow(i)); err != nil {
			return crashReceipt{err: err}
		}
	}
	var sent atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteHeaders: func() { sent.Store(true) },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", &payload)
	if err != nil {
		return crashReceipt{err: err}
	}
	resp, err := client.http.Do(req)
	if err != nil {
		return crashReceipt{attempted: true, sent: sent.Load(), err: err}
	}
	body, err := io.ReadAll(resp.Body)
	return crashReceipt{attempted: true, sent: true, status: resp.StatusCode, body: body, err: errors.Join(err, resp.Body.Close())}
}

func crashRow(i int) store.Row {
	ts := crashEpoch.Add(time.Duration(i) * time.Microsecond)
	if i%4 == 0 {
		ts = ts.AddDate(0, 0, -1)
	}
	var line [192]byte
	text := fmt.Appendf(line[:0], "Jan  2 00:00:00 svc sshd[%d]: Accepted password for svc%d from 192.0.2.%d port 53218 ssh2",
		i, i%32, i%254+1)
	return store.Row{TS: ts, Line: string(text)}
}

func walkCrashRows(t *testing.T, client serviceClient) [crashNewBatch]int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	bounds := url.Values{
		"start": {crashEpoch.AddDate(0, 0, -1).Format(time.RFC3339Nano)},
		"end":   {crashEpoch.AddDate(0, 0, 1).Format(time.RFC3339Nano)},
		"limit": {strconv.Itoa(crashBatchRows)},
		"page":  {"1"},
	}
	var counts [crashNewBatch]int
	cursors := make(map[string]bool)
	var previous time.Time
	for {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+bounds.Encode(), "", http.StatusOK)
		rows, err := store.Decode(body)
		if err != nil {
			t.Fatalf("decode recovered page: %v", err)
		}
		if len(rows) == 0 || len(rows) > crashBatchRows {
			t.Fatalf("unexpected recovered page size %d", len(rows))
		}
		for _, row := range rows {
			if !row.TS.After(previous) {
				t.Fatalf("duplicate or out-of-order timestamp %s after %s", row.TS, previous)
			}
			previous = row.TS
			epoch := crashEpoch
			if row.TS.Before(epoch) {
				epoch = crashEpoch.AddDate(0, 0, -1)
			}
			i := int(row.TS.Sub(epoch) / time.Microsecond)
			if i < 0 || i >= crashNewBatch*crashBatchRows {
				t.Fatalf("unexpected recovered timestamp %s", row.TS)
			}
			if want := crashRow(i); !row.TS.Equal(want.TS) || row.Line != want.Line {
				t.Fatalf("recovered row %d = %+v, want %+v", i, row, want)
			}
			counts[i/crashBatchRows]++
		}
		next := header.Get("Bog-Next-Cursor")
		if next == "" {
			return counts
		}
		if cursors[next] {
			t.Fatal("recovered cursor walk repeated a cursor")
		}
		cursors[next] = true
		bounds.Del("page")
		bounds.Set("cursor", next)
	}
}

func waitForCrashCheckpoint(t *testing.T, ctx context.Context, client serviceClient, p *child, minimum uint64) uint64 {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var status checkpointStatus
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/checkpointz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatalf("waiting for checkpoint at %d rows, last had %d: %v\n%s", minimum, status.Rows, err, p.logs.String())
		}
		body := serviceResponse(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("checkpoint status: %s %s", resp.Status, body)
		}
		status = decodeCheckpointStatus(t, resp.Header, body)
		if status.Rows >= minimum {
			return status.Rows
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("waiting for checkpoint at %d rows, last had %d: %v\n%s", minimum, status.Rows, ctx.Err(), p.logs.String())
		}
	}
}

func killCrashTestChild(t *testing.T, p *child) {
	t.Helper()
	killErr := p.signalAndWait(t, syscall.SIGKILL, 5*time.Second)
	var exit *exec.ExitError
	if !errors.As(killErr, &exit) {
		t.Fatalf("expected SIGKILL termination, got %v: %s", killErr, p.logs.String())
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL termination, got %v: %s", exit, p.logs.String())
	}
}

func waitForCrashTestHealth(t *testing.T, ctx context.Context, client serviceClient, p *child, port int) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	var last string
	for {
		select {
		case err := <-p.done:
			p.reaped = true
			t.Fatalf("server exited before /healthz succeeded: %v: %s", err, p.logs.String())
		case <-ctx.Done():
			t.Fatalf("/healthz did not return 200: %v (last response: %s)", ctx.Err(), last)
		default:
		}
		resp, err := client.http.Do(req)
		if err != nil {
			last = err.Error()
		} else {
			body := serviceResponse(t, resp)
			if resp.StatusCode == http.StatusOK {
				owns, err := listener.OwnsBind(p.cmd.Process.Pid, port, listener.BindLoopback)
				if err != nil || !owns {
					t.Fatalf("attribute /healthz response to child PID %d: owns=%t, %v", p.cmd.Process.Pid, owns, err)
				}
				return
			}
			last = resp.Status + " " + string(body)
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
		}
	}
}
