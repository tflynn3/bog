package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestRetainedRawQueryWorkBudget(t *testing.T) {
	const (
		workBudget     = 4_194_304
		batchRows      = 512
		totalRows      = 20480
		checkpointRows = 16384
		rare           = "fault=ECONNRESET/svc"
		absent         = "fault=EPROTO/missing"
	)

	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	addr, client := startupTestAddress(t)
	client.http.Transport = &http.Transport{}
	client.http.Timeout = 2 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	dir := privateDataDir(t)
	start := func() *child {
		t.Helper()
		started := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
			"-query-work-budget="+strconv.Itoa(workBudget))
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		t.Logf("time to healthy listener: %s", time.Since(started))
		return p
	}
	stop := func(p *child) {
		t.Helper()
		client.http.CloseIdleConnections()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("shutdown: %v\n%s", err, p.logs.String())
		}
	}

	p := start()
	epoch := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	stamp := func(i int) time.Time { return epoch.Add(time.Duration(i) * 200 * time.Millisecond) }
	var want []store.Row
	ingestCtx, cancelIngest := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancelIngest()
	ingestStarted := time.Now()
	for first := 0; first < totalRows; first += batchRows {
		payload := make([]byte, 0, batchRows*1024)
		for i := first; i < first+batchRows; i++ {
			line := retainedPruningFixtureLine(i, rare)
			ts := stamp(i)
			if i == 15000 || i == 16000 {
				want = append(want, store.Row{TS: ts, Line: line})
			}
			payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":\"%s\"}\n", ts.Format(checkpointJourneyMillis), line)
		}
		if len(payload) != batchRows*1024 {
			t.Fatalf("fixture batch at %d has %d bytes", first, len(payload))
		}
		client.expectResponseContext(t, ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
	}
	cancelIngest()
	ingestDone := time.Now()

	publishCtx, cancelPublish := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancelPublish()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		header, body := client.expectResponseContext(t, publishCtx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		ready := decodeCheckpointStatus(t, header, body)
		if ready.Rows >= checkpointRows {
			t.Logf("checkpoint reached %d rows %s after ingest began and %s after final acknowledgment",
				ready.Rows, time.Since(ingestStarted), time.Since(ingestDone))
			break
		}
		select {
		case <-tick.C:
		case <-publishCtx.Done():
			t.Fatalf("checkpoint reached %d rows: %v", ready.Rows, publishCtx.Err())
		}
	}
	cancelPublish()

	params := url.Values{
		"start": {epoch.Format(time.RFC3339Nano)},
		"end":   {stamp(checkpointRows).Format(time.RFC3339Nano)},
		"limit": {"10"},
	}
	query := func(ctx context.Context, literal string) time.Duration {
		t.Helper()
		params.Set("contains", literal)
		began := time.Now()
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		elapsed := time.Since(began)
		if next := header.Values("Bog-Next-Cursor"); len(next) != 0 {
			t.Fatalf("ordinary query issued cursor %q", next)
		}
		if literal == absent {
			if len(body) != 0 {
				t.Fatalf("absent literal returned %s", body)
			}
		} else {
			got, err := store.Decode(body)
			requireCheckpointOK(t, err)
			if !slices.EqualFunc(got, want, func(a, b store.Row) bool { return a.TS.Equal(b.TS) && a.Line == b.Line }) {
				t.Fatalf("rare literal returned %d rows or changed exact lines/order, want rows 15000 and 16000", len(got))
			}
		}
		return elapsed
	}
	queryCtx, cancelQuery := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancelQuery()
	var times [2][20]time.Duration
	for i := range times[0] {
		times[0][i] = query(queryCtx, rare)
		times[1][i] = query(queryCtx, absent)
	}
	params.Set("contains", "ZZZ")
	header, body := client.expectResponseContext(t, queryCtx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusServiceUnavailable)
	if string(body) != "query work budget exhausted\n" || len(header.Values("Bog-Next-Cursor")) != 0 {
		t.Fatalf("exhausted query returned body %q and cursor %q", body, header.Get("Bog-Next-Cursor"))
	}
	cancelQuery()
	for i, literal := range []string{rare, absent} {
		slices.Sort(times[i][:])
		p95 := times[i][18]
		t.Logf("%s full-response p95: %s", literal, p95)
		if p95 > time.Second {
			t.Errorf("%s full-response p95 = %s, want <= 1s", literal, p95)
		}
	}
	checkCheckpointProcessMemory(t, p)
	stop(p)

	p = start()
	query(t.Context(), rare)
	query(t.Context(), absent)
	checkCheckpointProcessMemory(t, p)
	stop(p)
}

func retainedPruningFixtureLine(i int, rare string) string {
	line := make([]byte, 0, 1024)
	switch i % 3 {
	case 0:
		line = fmt.Appendf(line, "app WARN checkout req=%d elapsed_ms=%d", i, i%503)
	case 1:
		line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i%997)
	case 2:
		line = fmt.Appendf(line, "kernel INFO dev=vd%d block=%d io_retry", i%8, i)
	}
	if i == 15000 || i == 16000 {
		line = append(line, ' ')
		line = append(line, rare...)
	}
	for j := 0; len(line) < 980; j++ {
		line = fmt.Appendf(line, " hop=%d peer=10.0.%d.%d route=/svc/%d retries=%d",
			j, (i+j)%31, 1+(i+7*j)%254, (i+j)%83, (i+j)%3)
	}
	return string(line[:980])
}
