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
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

const rawPruningWorkBudget = 4_194_304
const absentByteLiteral = "?"
const nineBytePruningHit = "E7142AX9Q-retry"
const nineBytePruningMiss = "E7142BX9Q-retry"

func TestRetainedNineBytePruning(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	for _, tc := range []struct {
		name              string
		total, batch, end int
		minCheckpoint     uint64
		matches           []int
	}{
		{"checkpoint", 20480, 512, 16384, 16384, []int{0, 12000, 12001, 16384}},
		{"wal", 12288, 96, 12288, 0, []int{1024, 12286, 12287}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
			defer cancel()
			addr, client := startupTestAddress(t)
			t.Cleanup(client.http.CloseIdleConnections)
			dir := privateDataDir(t)
			start := func() *child {
				t.Helper()
				p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
					"-query-work-budget="+strconv.Itoa(rawPruningWorkBudget))
				healthCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
				defer cancel()
				waitForCrashTestHealth(t, healthCtx, client, p, addr.Port)
				return p
			}
			checkpointRows := func(ctx context.Context) uint64 {
				t.Helper()
				h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
				return decodeCheckpointStatus(t, h, body).Rows
			}
			p := start()
			var want []store.Row
			ingestCtx, cancelIngest := context.WithTimeout(ctx, 30*time.Second)
			defer cancelIngest()
			for first := 0; first < tc.total; first += tc.batch {
				payload := make([]byte, 0, tc.batch*1024)
				for i := first; i < first+tc.batch; i++ {
					hit := slices.Contains(tc.matches, i)
					row := nineBytePruningRow(i, hit, tc.minCheckpoint == 0)
					if hit && i < tc.end {
						want = append(want, row)
					}
					payload = fmt.Appendf(payload, "{\"ts\":%q,\"line\":%q}\n", row.TS.Format(checkpointJourneyMillis), row.Line)
				}
				if len(payload) != tc.batch*1024 {
					t.Fatalf("batch at %d has %d bytes, want %d", first, len(payload), tc.batch*1024)
				}
				client.expectResponseContext(t, ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
			}
			cancelIngest()
			if tc.minCheckpoint != 0 {
				publishCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for checkpointRows(publishCtx) < tc.minCheckpoint {
					select {
					case <-tick.C:
					case <-publishCtx.Done():
						t.Fatalf("waiting for checkpoint: %v", publishCtx.Err())
					}
				}
			}

			wantBody := encodeCheckpointBatch(t, want)
			params := url.Values{
				"start": {nineBytePruningTimestamp(0).Format(checkpointJourneyMillis)},
				"end":   {nineBytePruningTimestamp(tc.end).Format(checkpointJourneyMillis)},
				"limit": {"10"},
			}
			checkQuery := func(phase, literal string, want []byte) {
				t.Helper()
				queryCtx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				params.Set("contains", literal)
				started := time.Now()
				h, body := client.expectResponseContext(t, queryCtx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
				t.Logf("%s %q full-response latency: %s", phase, literal, time.Since(started))
				if h.Get("Content-Type") != "application/x-ndjson" || len(h.Values("Bog-Next-Cursor")) != 0 {
					t.Fatalf("%s %q returned unexpected headers %v", phase, literal, h)
				}
				if !bytes.Equal(body, want) {
					t.Fatalf("%s %q changed exact NDJSON or order (got %d bytes, want %d)", phase, literal, len(body), len(want))
				}
			}
			check := func(phase string) {
				t.Helper()
				rows := checkpointRows(ctx)
				if rows < tc.minCheckpoint || tc.minCheckpoint == 0 && rows != 0 {
					t.Fatalf("%s: checkpoint rows = %d, minimum = %d, WAL-only = %t", phase, rows, tc.minCheckpoint, tc.minCheckpoint == 0)
				}
				for _, query := range []struct {
					literal string
					body    []byte
				}{
					{nineBytePruningHit, wantBody}, {nineBytePruningHit[:9], wantBody},
					{nineBytePruningMiss, nil}, {nineBytePruningMiss[:9], nil},
				} {
					checkQuery(phase, query.literal, query.body)
				}
				if tc.minCheckpoint != 0 {
					broad := url.Values{
						"start": params["start"], "end": params["end"],
						"contains": {nineBytePruningHit[:8]}, "page": {"1"}, "limit": {"1"},
					}
					controlCtx, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					expectRawPruningWorkExhaustion(t, client, controlCtx, broad)
				}
				checkCheckpointProcessMemory(t, p)
			}
			check("before restart")
			client.http.CloseIdleConnections()
			if tc.minCheckpoint != 0 {
				requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
			} else {
				var exit *exec.ExitError
				if err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second); !errors.As(err, &exit) ||
					exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("expected SIGKILL exit, got %v\n%s", err, p.logs.String())
				}
			}
			p = start()
			check("after restart")
			client.http.CloseIdleConnections()
			requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
		})
	}
}

func nineBytePruningTimestamp(ms int) time.Time {
	return time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
}

func nineBytePruningRow(i int, hit, walOnly bool) store.Row {
	line := make([]byte, 0, 980)
	switch i % 3 {
	case 0:
		line = fmt.Appendf(line, "app WARN req=%d ms=%d", i, i%503)
	case 1:
		line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i)
	case 2:
		line = fmt.Appendf(line, "kernel WARN dev=vd%d sector=%d", i%8, i)
	}
	for _, literal := range []string{nineBytePruningHit, nineBytePruningMiss} {
		for j := 0; j+8 <= len(literal); j++ {
			line = append(line, ' ')
			line = append(line, literal[j:j+8]...)
		}
	}
	if hit {
		line = append(line, ' ')
		line = append(line, nineBytePruningHit...)
	}
	for j := 0; len(line) < 980; j++ {
		line = fmt.Appendf(line, " hop=%d peer=10.0.0.%d route=/svc/%d", j, 1+(i+j)%61, (i+j)%31)
	}
	ms := i
	if walOnly && i == 12287 || !walOnly && i == 12001 {
		ms--
	}
	return store.Row{TS: nineBytePruningTimestamp(ms), Line: string(line[:980])}
}

func TestRetainedRawQueryWorkBudget(t *testing.T) {
	const (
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
		ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
			"-query-work-budget="+strconv.Itoa(rawPruningWorkBudget))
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
	stamp := func(i int) time.Time { return epoch.Add(time.Duration(i) * time.Millisecond) }
	var rareRows, markedRows, lowercaseRows []store.Row
	ingestCtx, cancelIngest := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelIngest()
	ingestStarted := time.Now()
	for first := 0; first < totalRows; first += batchRows {
		payload := make([]byte, 0, batchRows*1024)
		for i := first; i < first+batchRows; i++ {
			line := retainedPruningFixtureLine(i, rare)
			if strings.Contains(line, absentByteLiteral) {
				t.Fatalf("row %d contains the short negative control %q", i, absentByteLiteral)
			}
			ts := stamp(i)
			row := store.Row{TS: ts, Line: line}
			switch i {
			case 1024, 12000:
				markedRows = append(markedRows, row)
			case 1025, 11999:
				lowercaseRows = append(lowercaseRows, row)
			case 15000, 16000:
				rareRows = append(rareRows, row)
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
	t.Logf("ingested %d rows in %s", totalRows, ingestDone.Sub(ingestStarted))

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
	query := func(ctx context.Context, literal string, wantCursor bool, want []store.Row) string {
		t.Helper()
		params.Set("contains", literal)
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		cursors := header.Values("Bog-Next-Cursor")
		if wantCursor && (len(cursors) != 1 || cursors[0] == "") || !wantCursor && len(cursors) != 0 {
			t.Fatalf("query %q returned cursor headers %q, want one = %t", literal, cursors, wantCursor)
		}
		if len(want) == 0 {
			if len(body) != 0 {
				t.Fatalf("absent literal %q returned %q", literal, body)
			}
		} else {
			got, err := store.Decode(body)
			requireCheckpointOK(t, err)
			if !slices.EqualFunc(got, want, func(a, b store.Row) bool { return a.TS.Equal(b.TS) && a.Line == b.Line }) {
				t.Fatalf("query %q returned %d rows or changed exact lines/order, want %d exact fixture rows", literal, len(got), len(want))
			}
		}
		return header.Get("Bog-Next-Cursor")
	}
	walk := func(ctx context.Context, literal string) {
		t.Helper()
		params.Set("page", "1")
		params.Set("limit", "1")
		// Opening must pay for lookahead and certification within the same budget.
		cursor := query(ctx, literal, true, markedRows[:1])
		params.Del("page")
		params.Set("cursor", cursor)
		query(ctx, literal, false, markedRows[1:])
		params.Del("cursor")
		params.Set("limit", "10")
	}
	searches := []struct {
		literal string
		rows    []store.Row
	}{
		{"Z", markedRows}, {"z", lowercaseRows}, {absentByteLiteral, nil},
		{"E7", markedRows}, {"=E7", markedRows}, {"e=E7", markedRows}, {"e7", lowercaseRows}, {"Z9", nil},
		{rare, rareRows}, {absent, nil}, {"OOM", markedRows}, {"EIO", nil}, {"oom", lowercaseRows}, {"€", markedRows},
	}
	checkBoundsAndDenseByte := func(ctx context.Context) {
		t.Helper()
		params.Set("end", stamp(12000).Format(time.RFC3339Nano))
		query(ctx, "Z", false, markedRows[:1])
		params.Set("end", stamp(checkpointRows).Format(time.RFC3339Nano))

		// Opening a cursor over the dense literal must certify all pages.
		params.Set("limit", "1")
		query(ctx, "=", false, []store.Row{{TS: stamp(0), Line: retainedPruningFixtureLine(0, rare)}})
		params.Set("page", "1")
		expectRawPruningWorkExhaustion(t, client, ctx, params)
		params.Del("page")
		params.Set("limit", "10")
	}
	queryCtx, cancelQuery := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancelQuery()
	for _, search := range searches {
		measureRawPruningLatency(t, search.literal, func() { query(queryCtx, search.literal, false, search.rows) })
	}
	walk(queryCtx, "E7")
	walk(queryCtx, "OOM")
	checkBoundsAndDenseByte(queryCtx)
	cancelQuery()
	checkCheckpointProcessMemory(t, p)
	stop(p)

	p = start()
	h, body := client.expectResponseContext(t, t.Context(), http.MethodGet, "/checkpointz", "", http.StatusOK)
	if ready := decodeCheckpointStatus(t, h, body); ready.Rows < checkpointRows {
		t.Fatalf("restart selected %d checkpoint rows, want at least %d", ready.Rows, checkpointRows)
	}
	for _, search := range searches {
		query(t.Context(), search.literal, false, search.rows)
	}
	walk(t.Context(), "E7")
	walk(t.Context(), "OOM")
	checkBoundsAndDenseByte(t.Context())
	checkCheckpointProcessMemory(t, p)
	stop(p)
}

func expectRawPruningWorkExhaustion(t *testing.T, client serviceClient, ctx context.Context, params url.Values) {
	t.Helper()
	header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusServiceUnavailable)
	if string(body) != "query work budget exhausted\n" || len(header.Values("Bog-Next-Cursor")) != 0 {
		t.Fatalf("exhausted query %v returned body %q and cursor %q", params, body, header.Get("Bog-Next-Cursor"))
	}
}

func measureRawPruningLatency(t *testing.T, literal string, query func()) {
	t.Helper()
	var timings [20]time.Duration
	for i := range timings {
		began := time.Now()
		query()
		timings[i] = time.Since(began)
	}
	slices.Sort(timings[:])
	p95 := timings[18]
	t.Logf("%q full-response p95: %s", literal, p95)
	if p95 > time.Second {
		t.Errorf("%q full-response p95 = %s, want <= 1s", literal, p95)
	}
}

func retainedPruningFixtureLine(i int, rare string) string {
	line := make([]byte, 0, 1024)
	switch i % 3 {
	case 0:
		line = fmt.Appendf(line, "app WARN checkout req=%d ms=%d", i, i%503)
	case 1:
		line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i%997)
	case 2:
		line = fmt.Appendf(line, "kernel WARN dev=vd%d block=%d retry", i%8, i)
	}
	switch i {
	case 12:
		line = append(line, " a9n bdc cak"...)
	case 1024, 12000:
		line = append(line, " code=E7 error=OOM cost=€ state=Z"...)
	case 1025, 11999:
		line = append(line, " code=e7 error=oom state=z"...)
	case 15000, 16000:
		line = append(line, ' ')
		line = append(line, rare...)
	case 16384:
		line = append(line, " state=Z"...)
	}
	for j := 0; len(line) < 980; j++ {
		line = fmt.Appendf(line, " hop=%d peer=10.0.%d.%d route=/svc/%d",
			j, (i+j)%31, 1+(i+7*j)%254, (i+j)%83)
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
				started := time.Now()
				p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
					"-query-work-budget="+strconv.Itoa(rawPruningWorkBudget))
				healthCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
				defer cancel()
				waitForCrashTestHealth(t, healthCtx, client, p, addr.Port)
				t.Logf("time to healthy listener: %s", time.Since(started))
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
				if !tc.mixed && i == 12288 {
					ms = 12287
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
						if strings.Contains(row.Line, absentByteLiteral) {
							t.Fatalf("row %d contains the short negative control %q", j, absentByteLiteral)
						}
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
			ingestStarted := time.Now()
			ingest(ctx, 0, end, 30*time.Second)
			t.Logf("ingested %d rows in %s", end, time.Since(ingestStarted))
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
				walks := []struct {
					literal string
					cursor  string
				}{{literal: rare}, {literal: "OOM"}, {literal: "E7"}}
				for i := range walks {
					params.Set("contains", walks[i].literal)
					walks[i].cursor, _ = query(walkCtx, true, 1535)
				}
				ingest(walkCtx, 19456, 19457, 2*time.Second)
				params.Del("page")
				// The checkpoint and tail matches share a timestamp. The
				// earlier-ordinal checkpoint match was returned first.
				for _, walk := range walks {
					params.Set("contains", walk.literal)
					params.Set("cursor", walk.cursor)
					_, terminal := query(walkCtx, false, 17920)
					if _, replay := query(walkCtx, false, 17920); !bytes.Equal(replay, terminal) {
						t.Fatalf("terminal %q cursor replay changed body bytes", walk.literal)
					}
				}
				params.Del("cursor")
				params.Set("limit", "10")
				for _, walk := range walks {
					params.Set("contains", walk.literal)
					query(walkCtx, false, 19456, 1535, 17920)
				}
				assertCheckpoint(walkCtx, 16384)
			} else {
				assertCheckpoint(ctx, 0)
				queryCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				for _, search := range []struct {
					literal string
					ids     []int
				}{
					{"Z", []int{1024, 12287}}, {"z", []int{1025, 11999}}, {absentByteLiteral, nil},
					{"Z9", nil}, {"µ", []int{1024, 12287}}, {rare, tc.matches}, {absent, nil},
					{"OOM", []int{1024, 12000}}, {"EIO", nil},
				} {
					params.Set("contains", search.literal)
					measureRawPruningLatency(t, search.literal, func() { query(queryCtx, false, search.ids...) })
				}
				checkThreeByteQueries := func(ctx context.Context) {
					t.Helper()
					params.Set("contains", "OOM")
					query(ctx, false, 1024, 12000)
					params.Set("contains", "oom")
					query(ctx, false, 1025, 11999)
					params.Set("contains", "€")
					query(ctx, false, 1024, 12000)
					params.Set("contains", "EIO")
					query(ctx, false)

					params.Set("contains", "OOM")
					params.Set("page", "1")
					params.Set("limit", "1")
					cursor, _ := query(ctx, true, 1024)
					params.Del("page")
					params.Set("cursor", cursor)
					_, terminal := query(ctx, false, 12000)
					if _, replay := query(ctx, false, 12000); !bytes.Equal(replay, terminal) {
						t.Fatal("terminal OOM cursor replay changed body bytes")
					}
					params.Del("cursor")
					params.Set("limit", "10")
				}
				checkThreeByteQueries(queryCtx)
				params.Set("contains", "=")
				params.Set("limit", "1")
				query(queryCtx, false, 0)
				params.Set("page", "1")
				expectRawPruningWorkExhaustion(t, client, queryCtx, params)
				params.Del("page")
				params.Set("limit", "10")

				// Append a matching row at the timestamp of the last captured
				// match. Only a fresh query can see the newly acknowledged row.
				params.Set("page", "1")
				params.Set("limit", "1")
				walks := []struct {
					literal string
					cursor  string
				}{{literal: "Z"}, {literal: "µ"}}
				for i := range walks {
					params.Set("contains", walks[i].literal)
					walks[i].cursor, _ = query(queryCtx, true, 1024)
				}
				ingest(queryCtx, 12288, 12289, 2*time.Second)
				params.Del("page")
				for _, walk := range walks {
					params.Set("contains", walk.literal)
					params.Set("cursor", walk.cursor)
					_, terminal := query(queryCtx, false, 12287)
					if _, replay := query(queryCtx, false, 12287); !bytes.Equal(replay, terminal) {
						t.Fatalf("terminal %q cursor replay changed body bytes", walk.literal)
					}
				}
				params.Del("cursor")
				params.Set("limit", "10")
				checkAppendedQueries := func(ctx context.Context) {
					t.Helper()
					for _, literal := range []string{"Z", "µ"} {
						params.Set("contains", literal)
						query(ctx, false, 1024, 12287, 12288)
					}
					params.Set("contains", "z")
					query(ctx, false, 1025, 11999)
					params.Set("contains", absentByteLiteral)
					query(ctx, false)
				}
				checkAppendedQueries(queryCtx)
				assertCheckpoint(queryCtx, 0)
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
				params.Set("contains", "Z9")
				query(ctx, false)
				checkAppendedQueries(ctx)
				checkThreeByteQueries(ctx)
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
			line = fmt.Appendf(line, "app WARN job=%d ms=%d", i, i%503)
		case 1:
			line = fmt.Appendf(line, "access 198.51.100.%d GET /jobs/%d 503", 1+i%254, i%997)
		case 2:
			line = fmt.Appendf(line, "kernel WARN dev=vd%d block=%d retry", i%8, i)
		}
	}
	if rare {
		line = append(line, " fault=RESET/svc"...)
		if mixed {
			line = append(line, " code=OOM marker=E7"...)
		}
	}
	if !mixed {
		switch i {
		case 12:
			line = append(line, " a9n bdc cak"...)
		case 1024, 12000:
			line = append(line, " code=OOM cost=€"...)
		case 1025, 11999:
			line = append(line, " code=oom state=z"...)
		}
		switch i {
		case 1024, 12287, 12288:
			line = append(line, " unit=µ state=Z"...)
		}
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
		Start: start, End: start.Add(time.Minute),
	}}
	for _, literal := range []string{absentByteLiteral, "Z9", "EIO", nineBytePruningMiss[:9], nineBytePruningMiss} {
		t.Run(literal, func(t *testing.T) {
			req.Filter.Contains = literal
			probes := uint64(store.RetainedByteGramProbeCount(literal))
			budget := view.tail.SeekWork() + probes + 2*(1+probes)
			for _, tc := range []struct {
				name   string
				budget uint64
				err    error
			}{
				{"exact budget", budget, nil},
				{"one unit short", budget - 1, store.ErrQueryWorkExhausted},
			} {
				t.Run(tc.name, func(t *testing.T) {
					work := store.NewQueryWork(t.Context(), tc.budget)
					page, err := view.page(t.Context(), req, nil, work)
					if !errors.Is(err, tc.err) || len(page.Rows) != 0 || page.More {
						t.Fatalf("negative page = %+v, %v, want empty page, %v", page, err, tc.err)
					}
					if tc.err == nil && !errors.Is(work.Charge(1), store.ErrQueryWorkExhausted) {
						t.Fatal("exact budget left an unspent unit")
					}
				})
			}
		})
	}
}

func TestCommittedWALCommonSixByteWork(t *testing.T) {
	testCommittedWALCodeWork(t, 64, 6, "E7142AX-retry", "E7142BX-retry", []int{1024, 12287}, 512<<10,
		func(i int, hit bool) store.Row {
			return store.Row{TS: fiveByteTimestamp(i), Line: incidentCodeFixtureLine(i, hit, true)}
		})
}

func TestCommittedWALCommonSevenByteWork(t *testing.T) {
	testCommittedWALCodeWork(t, 64, 7, eightBytePruningHit, eightBytePruningMiss, []int{1024, 12286, 12287}, rawPruningWorkBudget,
		func(i int, hit bool) store.Row {
			return store.Row{TS: eightBytePruningTimestamp(i, true), Line: eightBytePruningLine(i, hit)}
		})
}

func TestCommittedWALCommonEightByteWork(t *testing.T) {
	testCommittedWALCodeWork(t, 96, 8, nineBytePruningHit, nineBytePruningMiss, []int{1024, 12286, 12287}, rawPruningWorkBudget,
		func(i int, hit bool) store.Row { return nineBytePruningRow(i, hit, true) })
}

func testCommittedWALCodeWork(t *testing.T, batch, commonWidth int, hit, miss string, matches []int, budget uint64, fixture func(int, bool) store.Row) {
	t.Helper()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	const total = 12288
	var hits []store.Row
	started := time.Now()
	for first := 0; first < total; first += batch {
		rows := make([]store.Row, 0, batch)
		for i := first; i < first+batch; i++ {
			rare := slices.Contains(matches, i)
			row := fixture(i, rare)
			rows = append(rows, row)
			if rare {
				hits = append(hits, row)
			}
		}
		requireCheckpointOK(t, s.AppendContext(t.Context(), encodeCheckpointBatch(t, rows), rows))
	}
	t.Logf("committed and indexed %d rows in %s", total, time.Since(started))
	s.mu.Lock()
	view, err := s.pinLocked(t.Context())
	s.mu.Unlock()
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, view.close()) })
	if frames := view.tail.FrameCount(); frames != total/batch {
		t.Fatalf("captured %d WAL frames, want %d", frames, total/batch)
	}
	req := httpapi.PageRequest{Limit: 10, Filter: httpapi.PageFilter{
		Start: fixture(0, false).TS, End: fixture(total, false).TS,
	}}
	for _, tc := range []struct {
		literal       string
		want          []store.Row
		maxCandidates int
		maxWork       uint64
	}{
		{hit[:commonWidth+1], hits, 4, 256 << 10},
		{miss[:commonWidth+1], nil, 0, 32 << 10},
		{hit, hits, 4, 256 << 10},
		{miss, nil, 0, 32 << 10},
	} {
		req.Filter.Contains = tc.literal
		probes := store.PrepareRetainedByteGramProbes(nil, tc.literal)
		var fragmentProbes []store.RetainedByteGramProbes
		for i := 0; i+commonWidth <= len(tc.literal); i++ {
			fragmentProbes = append(fragmentProbes, store.PrepareRetainedByteGramProbes(nil, tc.literal[i:i+commonWidth]))
		}
		candidates := 0
		requireCheckpointOK(t, view.tail.Scan(req.Filter.Start, req.Filter.End, func(f wal.Frame) (bool, error) {
			for _, fragment := range fragmentProbes {
				if !f.MayContain(fragment) {
					t.Fatalf("WAL frame %d lacks common %d-byte fragments of %q", f.FirstOrdinal, commonWidth, tc.literal)
				}
			}
			if f.MayContain(probes) {
				candidates++
			}
			return false, nil
		}, nil))
		if candidates > tc.maxCandidates {
			t.Fatalf("%q selects %d/%d WAL frames, want at most %d", tc.literal, candidates, view.tail.FrameCount(), tc.maxCandidates)
		}
		work := store.NewQueryWork(t.Context(), budget)
		page, err := view.page(t.Context(), req, nil, work)
		requireCheckpointOK(t, err)
		if len(page.Rows) != len(tc.want) || page.More {
			t.Fatalf("query %q returned %d rows, more=%t, want %d exact rows and no continuation", tc.literal, len(page.Rows), page.More, len(tc.want))
		}
		for i, got := range page.Rows {
			if !got.Row.TS.Equal(tc.want[i].TS) || got.Row.Line != tc.want[i].Line {
				t.Fatalf("query %q changed row %d", tc.literal, i)
			}
		}
		used := uint64(budget)
		for n := uint64(budget); n > 0; n >>= 1 {
			if err := work.Charge(n); err == nil {
				used -= n
			} else if !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatal(err)
			}
		}
		if used > tc.maxWork {
			t.Fatalf("query %q charged %d units, want at most %d", tc.literal, used, tc.maxWork)
		}
		t.Logf("%q selects %d/%d WAL frames and uses %d units; all frames contain its %d-byte fragments",
			tc.literal, candidates, view.tail.FrameCount(), used, commonWidth)
	}
}

func TestRetainedArchiveShortWindowWithBackfill(t *testing.T) {
	ctx := t.Context()
	s := openRawLiteralTestStorage(t)
	const literal = "café Worker retry"
	const total, batch = 8192, 512
	stamp := nineBytePruningTimestamp
	windowStart, windowEnd := stamp(62), stamp(65)
	duplicate := store.Row{TS: stamp(63), Line: " " + literal + " "}
	outside := store.Row{TS: windowEnd, Line: literal + " exclusive"}
	for first := 0; first < total; first += batch {
		rows := make([]store.Row, batch)
		for i := range rows {
			id := first + i
			rows[i] = store.Row{TS: stamp(id), Line: fmt.Sprintf("worker=%d status=idle peer=10.0.0.%d", id%32, id%255)}
			switch id {
			case 63, 64:
				rows[i] = duplicate
			case 65:
				rows[i] = outside
			}
		}
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: total}))
	if g := s.current; g.ArchiveCount == 0 || g.PackedRows != total {
		t.Fatalf("expected a packed archive, got %+v", g)
	}

	query := func(req httpapi.PageRequest, more bool, want ...store.Row) httpapi.PageResult {
		t.Helper()
		req.ScanBytes = s.PageScanBytes(req)
		got, err := s.Page(ctx, req, store.NewQueryWork(ctx, 64<<10))
		requireCheckpointOK(t, err)
		if got.More != more || len(got.Rows) != len(want) {
			t.Fatalf("page = %+v, want %d rows, more=%t", got, len(want), more)
		}
		for i, row := range got.Rows {
			if !row.Row.TS.Equal(want[i].TS) || row.Row.Line != want[i].Line {
				t.Fatalf("row %d = %+v, want %+v", i, row.Row, want[i])
			}
		}
		return got
	}
	filter := httpapi.PageFilter{Start: windowStart, End: windowEnd}
	req := httpapi.PageRequest{Filter: filter, Limit: 10, LastPositionOnly: true}
	neighbor := store.Row{TS: stamp(62), Line: "worker=30 status=idle peer=10.0.0.62"}
	requireCheckpointOK(t, s.Release(query(req, false, neighbor, duplicate, duplicate).Capture))

	backfill := store.Row{TS: duplicate.TS, Line: "acknowledged " + literal}
	lowercase := store.Row{TS: duplicate.TS, Line: strings.ToLower(literal)}
	req.Filter.Contains, req.Limit, req.Snapshot = literal, 1, true
	first := query(req, true, duplicate)
	requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, []store.Row{backfill, lowercase}), []store.Row{backfill, lowercase}))
	resume := req
	resume.Capture, resume.After = first.Capture, first.Rows[0].Position
	query(resume, false, duplicate)
	requireCheckpointOK(t, s.Release(first.Capture))

	req.Limit, req.Snapshot = 10, false
	requireCheckpointOK(t, s.Release(query(req, false, duplicate, duplicate, backfill).Capture))
	req.Filter.Contains = ""
	requireCheckpointOK(t, s.Release(query(req, false, neighbor, duplicate, duplicate, backfill, lowercase).Capture))
	req.Filter.Contains = "café Worker Retry"
	requireCheckpointOK(t, s.Release(query(req, false).Capture))

	// Exercise fresh, unfiltered PageSource windows while the committed tail
	// changes, including postings at the exclusive end. The rows in these
	// windows remain the same even as captures pin different WAL prefixes.
	live := []store.Row{
		{TS: windowEnd, Line: literal + " in a new frame at the end"},
		{TS: windowEnd.Add(time.Millisecond), Line: " café exact outside "},
	}
	payload := encodeCheckpointBatch(t, live)
	var writer sync.WaitGroup
	var appendErr error
	started := make(chan struct{})
	writer.Go(func() {
		close(started)
		for range 16 {
			if appendErr = s.AppendContext(ctx, payload, live); appendErr != nil {
				return
			}
		}
	})
	t.Cleanup(writer.Wait)
	<-started
	for i := range 16 {
		req.Filter = httpapi.PageFilter{Start: stamp(100 + 4*i), End: stamp(104 + 4*i)}
		var want [4]store.Row
		for j := range want {
			id := 100 + 4*i + j
			want[j] = store.Row{TS: stamp(id), Line: fmt.Sprintf("worker=%d status=idle peer=10.0.0.%d", id%32, id%255)}
		}
		requireCheckpointOK(t, s.Release(query(req, false, want[:]...).Capture))
		req.Filter = filter
		requireCheckpointOK(t, s.Release(query(req, false, neighbor, duplicate, duplicate, backfill, lowercase).Capture))
	}
	writer.Wait()
	requireCheckpointOK(t, appendErr)
}
