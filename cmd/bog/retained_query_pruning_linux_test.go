package main

import (
	"bytes"
	"context"
	"errors"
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

	"bog/internal/httpapi"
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

func TestCommittedWALRawQueryWorkBudget(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	const rare, absent = "fault=RESET/svc", "fault=UNSEEN/none"
	epoch := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	stamp := func(ms int) time.Time { return epoch.Add(time.Duration(ms) * time.Millisecond) }
	for _, tc := range []struct {
		name    string
		mixed   bool
		matches []int
	}{
		{"tail-only crash recovery", false, []int{8192, 12000}},
		{"checkpoint and backfilled tail cursor", true, []int{1535, 17920, 19456}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
			defer cancel()
			addr, client := startupTestAddress(t)
			client.http.Transport = &http.Transport{}
			client.http.Timeout = 2 * time.Second
			t.Cleanup(client.http.CloseIdleConnections)
			dir := privateDataDir(t)
			start := func() *child {
				t.Helper()
				p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
					"-query-work-budget=4194304")
				healthCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
				defer cancel()
				waitForCrashTestHealth(t, healthCtx, client, p, addr.Port)
				return p
			}
			fixture := func(i int) store.Row {
				ms := i
				if tc.mixed && i >= 16384 {
					ms = 19455 - i
					if i == 19456 {
						ms = 100
					}
				}
				return store.Row{TS: stamp(ms), Line: committedWALFixtureLine(i, tc.mixed, slices.Contains(tc.matches, i))}
			}
			ingest := func(ctx context.Context, first, end int, within time.Duration) {
				t.Helper()
				ingestCtx, cancel := context.WithTimeout(ctx, within)
				defer cancel()
				for i := first; i < end; {
					hi := min(i+64, end)
					payload := make([]byte, 0, (hi-i)*1024)
					for j := i; j < hi; j++ {
						row := fixture(j)
						payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":\"%s\"}\n", row.TS.Format(checkpointJourneyMillis), row.Line)
					}
					if len(payload) != (hi-i)*1024 {
						t.Fatalf("fixture rows %d–%d have %d bytes", i, hi-1, len(payload))
					}
					client.expectResponseContext(t, ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
					i = hi
				}
			}
			checkpointRows := func(ctx context.Context) uint64 {
				t.Helper()
				header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
				return decodeCheckpointStatus(t, header, body).Rows
			}
			assertCheckpoint := func(ctx context.Context, want uint64) {
				t.Helper()
				if got := checkpointRows(ctx); got != want {
					t.Fatalf("checkpoint rows = %d, want %d", got, want)
				}
			}
			expectRows := func(body []byte, ids ...int) {
				t.Helper()
				if len(ids) == 0 {
					if len(body) != 0 {
						t.Fatalf("absent marker returned %q", body)
					}
					return
				}
				got, err := store.Decode(body)
				requireCheckpointOK(t, err)
				if len(got) != len(ids) {
					t.Fatalf("query returned %d rows, want %d", len(got), len(ids))
				}
				for j, id := range ids {
					want := fixture(id)
					if !got[j].TS.Equal(want.TS) || got[j].Line != want.Line {
						t.Fatalf("result %d: got %+v, want fixture row %d (%+v)", j, got[j], id, want)
					}
				}
			}
			end := 12288
			if tc.mixed {
				end = 16384
			}
			params := url.Values{
				"start": {epoch.Format(time.RFC3339Nano)}, "end": {stamp(end).Format(time.RFC3339Nano)},
				"contains": {rare}, "limit": {"10"},
			}
			query := func(ctx context.Context, wantCursor bool, ids ...int) (string, []byte) {
				t.Helper()
				h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
				cursors := h.Values("Bog-Next-Cursor")
				if wantCursor && (len(cursors) != 1 || cursors[0] == "") || !wantCursor && len(cursors) != 0 {
					t.Fatalf("query cursor headers = %q, want one = %t", cursors, wantCursor)
				}
				expectRows(body, ids...)
				return h.Get("Bog-Next-Cursor"), body
			}
			p := start()
			ingest(ctx, 0, end, 30*time.Second)
			if tc.mixed {
				publishCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for checkpointRows(publishCtx) != 16384 {
					select {
					case <-tick.C:
					case <-publishCtx.Done():
						t.Fatalf("wait for checkpoint: %v", publishCtx.Err())
					}
				}
				cancel()
				ingest(ctx, 16384, 19456, 15*time.Second)
				walkCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				params.Set("page", "1")
				params.Set("limit", "1")
				cursor, _ := query(walkCtx, true, 1535)
				ingest(walkCtx, 19456, 19457, 2*time.Second)
				params.Del("page")
				params.Set("cursor", cursor)
				_, terminal := query(walkCtx, false, 17920)
				if _, replay := query(walkCtx, false, 17920); !bytes.Equal(replay, terminal) {
					t.Fatal("terminal cursor replay changed body bytes")
				}
				params.Del("cursor")
				params.Set("limit", "10")
				query(walkCtx, false, 19456, 1535, 17920)
				assertCheckpoint(walkCtx, 16384)
			} else {
				assertCheckpoint(ctx, 0)
				queryCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				var timings [2][20]time.Duration
				for i := range timings[0] {
					params.Set("contains", rare)
					began := time.Now()
					query(queryCtx, false, tc.matches...)
					timings[0][i] = time.Since(began)
					params.Set("contains", absent)
					began = time.Now()
					query(queryCtx, false)
					timings[1][i] = time.Since(began)
				}
				for i, literal := range []string{rare, absent} {
					slices.Sort(timings[i][:])
					p95 := timings[i][18]
					t.Logf("%q full-response p95: %s", literal, p95)
					if p95 > time.Second {
						t.Errorf("%q full-response p95 = %s, want <= 1s", literal, p95)
					}
				}
				params.Set("contains", "ZZZ")
				h, body := client.expectResponseContext(t, queryCtx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusServiceUnavailable)
				if string(body) != "query work budget exhausted\n" || len(h.Values("Bog-Next-Cursor")) != 0 {
					t.Fatalf("short literal budget rejection returned body %q and cursor %q", body, h.Get("Bog-Next-Cursor"))
				}
				cancel()
				checkCheckpointProcessMemory(t, p)
				client.http.CloseIdleConnections()
				var exit *exec.ExitError
				if err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second); !errors.As(err, &exit) ||
					exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("crash fixture exit: %v", err)
				}
				p = start()
				assertCheckpoint(ctx, 0)
				params.Set("contains", rare)
				query(ctx, false, tc.matches...)
				params.Set("contains", absent)
				query(ctx, false)
				checkCheckpointProcessMemory(t, p)
			}
			client.http.CloseIdleConnections()
			if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
				t.Fatalf("shutdown: %v\n%s", err, p.logs.String())
			}
		})
	}
}

func committedWALFixtureLine(i int, mixed, rare bool) string {
	line := make([]byte, 0, 1024)
	if mixed {
		switch i % 3 {
		case 0:
			line = fmt.Appendf(line, "app WARN job=%d", i)
		case 1:
			line = fmt.Appendf(line, "access 198.51.100.%d GET /jobs/%d 503", 1+i%254, i)
		case 2:
			line = fmt.Appendf(line, "kernel WARN block=%d io_retry", i)
		}
	} else {
		switch i % 3 {
		case 0:
			line = fmt.Appendf(line, "app WARN checkout req=%d", i)
		case 1:
			line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i)
		case 2:
			line = fmt.Appendf(line, "kernel INFO dev=vd%d block=%d io_retry", i%8, i)
		}
	}
	if rare {
		line = append(line, " fault=RESET/svc"...)
	}
	for j := 0; len(line) < 980; j++ {
		p, q := (i+j)%31, 1+(i+7*j)%254
		if mixed {
			line = fmt.Appendf(line, " hop=%d peer=10.1.%d.%d", j, p, q)
		} else {
			line = fmt.Appendf(line, " hop=%d peer=10.0.%d.%d route=/svc/%d", j, p, q, (i+j)%83)
		}
	}
	return string(line[:980])
}

func TestCommittedWALNegativeProbeWork(t *testing.T) {
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range 2 {
		rows := []store.Row{{TS: start.Add(time.Duration(i) * time.Second), Line: "a routine request"}}
		requireCheckpointOK(t, s.AppendContext(t.Context(), encodeCheckpointBatch(t, rows), rows))
	}
	s.mu.Lock()
	view, err := s.pinLocked(t.Context())
	s.mu.Unlock()
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, view.close()) })
	req := httpapi.PageRequest{Limit: 1, Filter: httpapi.PageFilter{
		Start: start, End: start.Add(time.Minute), Contains: "missing marker",
	}}
	probes := uint64(store.ByteGramProbeCount(req.Filter.Contains))
	budget := view.tail.SeekWork() + probes + 2*(1+probes)
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		budget uint64
		err    error
	}{
		{"exact budget", t.Context(), budget, nil},
		{"one unit short", t.Context(), budget - 1, store.ErrQueryWorkExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, err := view.page(tc.ctx, req, nil, store.NewQueryWork(tc.ctx, tc.budget))
			if !errors.Is(err, tc.err) || len(page.Rows) != 0 || page.More {
				t.Fatalf("negative page = %+v, %v, want empty page, %v", page, err, tc.err)
			}
		})
	}
}
