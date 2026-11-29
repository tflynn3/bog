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

	"bog/internal/store"
)

const eightBytePruningHit = "E7142AX9-retry"
const eightBytePruningMiss = "E7142BX9-retry"

func TestRetainedEightBytePruning(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	for _, tc := range []struct {
		name              string
		total, batch, end int
		checkpoint        uint64
		matches           []int
	}{
		{"checkpoint", 20480, 512, 16384, 16384, []int{0, 12000, 16384}},
		{"wal", 12288, 64, 12288, 0, []int{1024, 12286, 12287}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 114*time.Second)
			defer cancel()
			addr, client := startupTestAddress(t)
			client.http.Timeout = 5 * time.Second
			client.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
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
			stop := func(p *child) {
				t.Helper()
				if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
					t.Fatalf("shutdown: %v\n%s", err, p.logs.String())
				}
			}
			checkpointRows := func(ctx context.Context) uint64 {
				t.Helper()
				h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
				return decodeCheckpointStatus(t, h, body).Rows
			}
			checkCheckpoint := func() {
				t.Helper()
				if got := checkpointRows(ctx); got < tc.checkpoint || tc.checkpoint == 0 && got != 0 {
					t.Fatalf("checkpoint has %d rows, want zero for WAL or at least %d for history", got, tc.checkpoint)
				}
			}

			p := start()
			var want []store.Row
			ingestCtx, cancelIngest := context.WithTimeout(ctx, 30*time.Second)
			defer cancelIngest()
			ingestStarted := time.Now()
			for first := 0; first < tc.total; first += tc.batch {
				payload := make([]byte, 0, tc.batch*1024)
				for i := first; i < first+tc.batch; i++ {
					ts := eightBytePruningTimestamp(i, tc.checkpoint == 0)
					hit := slices.Contains(tc.matches, i)
					line := eightBytePruningLine(i, hit)
					if hit && i < tc.end {
						want = append(want, store.Row{TS: ts, Line: line})
					}
					payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":\"%s\"}\n", ts.Format(checkpointJourneyMillis), line)
				}
				if len(payload) != tc.batch*1024 {
					t.Fatalf("ingest batch at %d has %d bytes, want %d", first, len(payload), tc.batch*1024)
				}
				client.expectResponseContext(t, ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
			}
			cancelIngest()
			t.Logf("acknowledged %d rows in %s", tc.total, time.Since(ingestStarted))

			if tc.checkpoint != 0 {
				publishCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for checkpointRows(publishCtx) < tc.checkpoint {
					select {
					case <-tick.C:
					case <-publishCtx.Done():
						t.Fatalf("waiting for checkpoint: %v", publishCtx.Err())
					}
				}
			}
			checkCheckpoint()

			wantBody := encodeCheckpointBatch(t, want)
			params := url.Values{
				"start": {fiveByteTimestamp(0).Format(checkpointJourneyMillis)},
				"end":   {fiveByteTimestamp(tc.end).Format(checkpointJourneyMillis)},
				"limit": {"10"},
			}
			checkQueries := func(phase string) {
				t.Helper()
				if !t.Run(phase, func(t *testing.T) {
					for _, query := range []struct {
						literal string
						body    []byte
					}{
						{eightBytePruningHit, wantBody},
						{eightBytePruningMiss, nil},
						{eightBytePruningHit[:8], wantBody},
						{eightBytePruningMiss[:8], nil},
					} {
						queryCtx, cancel := context.WithTimeout(ctx, time.Second)
						params.Set("contains", query.literal)
						started := time.Now()
						h, body := client.expectResponseContext(t, queryCtx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
						cancel()
						if h.Get("Content-Type") != "application/x-ndjson" || len(h.Values("Bog-Next-Cursor")) != 0 {
							t.Fatalf("query %q returned unexpected headers %v", query.literal, h)
						}
						if !bytes.Equal(body, query.body) {
							t.Fatalf("query %q did not return exact, ordered NDJSON (got %d bytes, want %d)", query.literal, len(body), len(query.body))
						}
						t.Logf("%q full-response latency: %s", query.literal, time.Since(started))
					}
					if tc.checkpoint != 0 {
						broad := url.Values{
							"start": params["start"], "end": params["end"],
							"contains": {eightBytePruningHit[:7]}, "limit": {"1"}, "page": {"1"},
						}
						controlCtx, cancel := context.WithTimeout(ctx, time.Second)
						defer cancel()
						expectRawPruningWorkExhaustion(t, client, controlCtx, broad)
					}
				}) {
					t.FailNow()
				}
			}

			checkQueries("before restart")
			checkCheckpointProcessMemory(t, p)
			if tc.checkpoint != 0 {
				stop(p)
			} else {
				var exit *exec.ExitError
				err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
				if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("expected SIGKILL exit, got %v\n%s", err, p.logs.String())
				}
			}
			p = start()
			checkCheckpoint()
			checkQueries("after restart")
			checkCheckpointProcessMemory(t, p)
			stop(p)
		})
	}
}

func eightBytePruningTimestamp(i int, walOnly bool) time.Time {
	if walOnly && i == 12287 {
		i--
	}
	return fiveByteTimestamp(i)
}

func eightBytePruningLine(i int, hit bool) string {
	line := make([]byte, 0, 1024)
	switch i % 3 {
	case 0:
		line = fmt.Appendf(line, "app WARN req=%d ms=%d", i, i%503)
	case 1:
		line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i)
	case 2:
		line = fmt.Appendf(line, "kernel WARN dev=vd%d sector=%d", i%8, i)
	}
	for _, literal := range []string{eightBytePruningHit, eightBytePruningMiss} {
		for j := 0; j+7 <= len(literal); j++ {
			line = append(line, ' ')
			line = append(line, literal[j:j+7]...)
		}
	}
	if hit {
		line = append(line, ' ')
		line = append(line, eightBytePruningHit...)
	}
	for j := 0; len(line) < 980; j++ {
		line = fmt.Appendf(line, " hop=%d peer=10.0.0.%d route=/svc/%d", j, 1+(i+j)%61, (i+j)%31)
	}
	return string(line[:980])
}
