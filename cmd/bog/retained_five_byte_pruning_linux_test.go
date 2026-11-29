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

func TestRetainedFiveBytePruning(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	for _, tc := range []struct {
		name           string
		total, batch   int
		end            int
		checkpointRows uint64
		rare           []int
	}{
		{"checkpointed history", 20480, 512, 16384, 16384, []int{1024, 12000}},
		{"committed WAL", 12288, 64, 12288, 0, []int{1024, 12287, 12288}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := time.Now()
			t.Cleanup(func() {
				if elapsed := time.Since(started); elapsed > 115*time.Second {
					t.Errorf("journey including process cleanup took %s, want <= 115s", elapsed)
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 113*time.Second)
			defer cancel()
			addr, client := startupTestAddress(t)
			client.http.Timeout = 2 * time.Second
			client.http.CheckRedirect = func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}
			dir := privateDataDir(t)
			start := func() *child {
				t.Helper()
				started := time.Now()
				healthCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
				defer cancel()
				p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
					"-query-work-budget="+strconv.Itoa(rawPruningWorkBudget))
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
			fixture := func(i int) store.Row {
				ms := i
				if tc.checkpointRows == 0 && i == tc.end {
					ms--
				}
				return store.Row{
					TS:   fiveByteTimestamp(ms),
					Line: fiveByteFixtureLine(i, slices.Contains(tc.rare, i)),
				}
			}
			ingest := func(first, end int) {
				t.Helper()
				started := time.Now()
				ingestCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				acknowledged := 0
				for i := first; i < end; i += tc.batch {
					hi := min(i+tc.batch, end)
					payload := make([]byte, 0, (hi-i)*1024)
					for j := i; j < hi; j++ {
						row := fixture(j)
						payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":\"%s\"}\n", row.TS.Format(checkpointJourneyMillis), row.Line)
					}
					if len(payload) != (hi-i)*1024 {
						t.Fatalf("fixture rows [%d,%d) have %d bytes", i, hi, len(payload))
					}
					// The client disables keep-alives and redirects. Submit each
					// batch once and count it only after its 204.
					client.expectResponseContext(t, ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
					acknowledged++
				}
				t.Logf("rows [%d,%d): %d batches acknowledged with 204 in %s", first, end, acknowledged, time.Since(started))
			}
			checkpoint := func(ctx context.Context) uint64 {
				t.Helper()
				h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
				return decodeCheckpointStatus(t, h, body).Rows
			}
			checkCheckpoint := func() {
				t.Helper()
				rows := checkpoint(ctx)
				if rows < tc.checkpointRows || tc.checkpointRows == 0 && rows != 0 {
					t.Fatalf("checkpoint has %d rows, want zero for WAL-only or at least %d", rows, tc.checkpointRows)
				}
			}
			params := url.Values{
				"start": {fiveByteTimestamp(0).Format(checkpointJourneyMillis)},
				"end":   {fiveByteTimestamp(tc.end).Format(checkpointJourneyMillis)},
				"limit": {"10"},
			}
			query := func(t *testing.T, literal string, more bool, ids ...int) (string, []byte) {
				t.Helper()
				params.Set("contains", literal)
				h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
				cursors := h.Values("Bog-Next-Cursor")
				if more && (len(cursors) != 1 || cursors[0] == "") || !more && len(cursors) != 0 {
					t.Fatalf("query %v returned cursor headers %q, want one = %t", params, cursors, more)
				}
				if len(ids) == 0 {
					if len(body) != 0 {
						t.Fatalf("absent literal %q returned %d bytes", literal, len(body))
					}
					return "", body
				}
				got, err := store.Decode(body)
				requireCheckpointOK(t, err)
				if len(got) != len(ids) {
					t.Fatalf("query returned %d rows, want %d", len(got), len(ids))
				}
				for j, id := range ids {
					want := fixture(id)
					if !got[j].TS.Equal(want.TS) || got[j].Line != want.Line {
						t.Fatalf("result %d differs from fixture row %d in timestamp or exact line", j, id)
					}
				}
				return h.Get("Bog-Next-Cursor"), body
			}
			checkQueries := func(phase string) {
				t.Helper()
				t.Run(phase, func(t *testing.T) {
					t.Run("rare", func(t *testing.T) {
						measureRawPruningLatency(t, "E502A", func() { query(t, "E502A", false, tc.rare...) })
					})
					t.Run("absent", func(t *testing.T) {
						measureRawPruningLatency(t, "E502B", func() { query(t, "E502B", false) })
					})
					if tc.checkpointRows != 0 {
						params.Set("contains", "E502")
						params.Set("page", "1")
						params.Set("limit", "1")
						defer params.Del("page")
						defer params.Set("limit", "10")
						expectRawPruningWorkExhaustion(t, client, ctx, params)
					}
				})
			}

			p := start()
			ingest(0, tc.total)
			if tc.checkpointRows != 0 {
				publishCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for checkpoint(publishCtx) < tc.checkpointRows {
					select {
					case <-tick.C:
					case <-publishCtx.Done():
						t.Fatalf("wait for checkpoint: %v", publishCtx.Err())
					}
				}
				cancel()
			} else {
				checkCheckpoint()
				params.Set("page", "1")
				params.Set("limit", "1")
				cursor, _ := query(t, "E502A", true, 1024)
				ingest(12288, 12289)
				params.Del("page")
				params.Set("cursor", cursor)
				_, terminal := query(t, "E502A", false, 12287)
				if _, replay := query(t, "E502A", false, 12287); !bytes.Equal(replay, terminal) {
					t.Fatal("terminal cursor replay changed response bytes")
				}
				params.Del("cursor")
				params.Set("limit", "10")
			}
			checkQueries("before restart")
			checkCheckpoint()
			checkCheckpointProcessMemory(t, p)
			if tc.checkpointRows == 0 {
				err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("expected SIGKILL exit, got %v\n%s", err, p.logs.String())
				}
			} else {
				stop(p)
			}

			p = start()
			checkCheckpoint()
			checkQueries("after restart")
			checkCheckpointProcessMemory(t, p)
			stop(p)
		})
	}
}

func fiveByteTimestamp(ms int) time.Time {
	return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
}

func fiveByteFixtureLine(i int, rare bool) string {
	line := make([]byte, 0, 1024)
	switch i % 3 {
	case 0:
		line = fmt.Appendf(line, "app WARN req=%d elapsed_ms=%d", i, i%503)
	case 1:
		line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i)
	case 2:
		line = fmt.Appendf(line, "kernel WARN dev=vd%d block=%d", i%8, i)
	}
	code := [...]string{"E502C", "F502A", "F502B"}[i%3]
	if rare {
		code = "E502A"
	}
	line = append(line, " code="...)
	line = append(line, code...)
	for j := 0; len(line) < 980; j++ {
		line = fmt.Appendf(line, " hop=%d peer=10.0.0.%d route=/svc/%d", j, 1+(i+j)%61, (i+j)%31)
	}
	return string(line[:980])
}
