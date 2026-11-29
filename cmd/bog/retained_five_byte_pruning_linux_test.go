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

func TestRetainedIncidentCodePruning(t *testing.T) {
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
		commonSix      bool
	}{
		{"checkpointed history", 20480, 512, 16384, 16384, []int{1024, 12000}, false},
		{"committed WAL", 12288, 64, 12288, 0, []int{1024, 12287, 12288}, false},
		{"common six-byte fragments in checkpointed history", 20480, 512, 16384, 16384, []int{1024, 12000}, true},
		{"common six-byte fragments in committed WAL", 12288, 64, 12288, 0, []int{1024, 12287}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := time.Now()
			t.Cleanup(func() {
				if elapsed := time.Since(started); elapsed > 115*time.Second {
					t.Errorf("journey including process cleanup took %s, want <= 115s", elapsed)
				}
			})
			deadline := started.Add(113 * time.Second)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			addr, client := startupTestAddress(t)
			client.http.Timeout = 2 * time.Second
			client.http.CheckRedirect = func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}
			ingestHTTP := *client.http
			ingestHTTP.Timeout = 0 // The complete ingest has a 30-second deadline.
			ingestClient := serviceClient{base: client.base, http: &ingestHTTP}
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
				started := time.Now()
				if err := p.signalAndWait(t, syscall.SIGTERM, min(4*time.Second, time.Until(deadline))); err != nil {
					t.Fatalf("shutdown: %v\n%s", err, p.logs.String())
				}
				t.Logf("SIGTERM exit 0 and reaped in %s", time.Since(started))
			}
			fixture := func(i int) store.Row {
				ms := i
				if tc.checkpointRows == 0 && i == tc.end {
					ms--
				}
				// The additional history match sits exactly at the exclusive end.
				rare := slices.Contains(tc.rare, i) || tc.commonSix && tc.checkpointRows != 0 && i == tc.end
				return store.Row{
					TS:   fiveByteTimestamp(ms),
					Line: incidentCodeFixtureLine(i, rare, tc.commonSix),
				}
			}
			ingest := func(p *child, first, end int) {
				t.Helper()
				started := time.Now()
				ingestCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				acknowledged := 0
				i := first
				defer func() {
					if i >= end {
						return
					}
					hi := min(i+tc.batch, end)
					t.Logf("ingest PID %d: rows [%d,%d) (%d bytes) failed after %d acknowledged batches in %s",
						p.cmd.Process.Pid, i, hi, (hi-i)*1024, acknowledged, time.Since(started))
					select {
					case err := <-p.done:
						p.reaped = true
						t.Logf("server exited during ingest: %v\n%s", err, p.logs.String())
					default:
					}
				}()
				for ; i < end; i += tc.batch {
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
					ingestClient.expectResponseContext(t, ingestCtx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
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
				statusCtx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				rows := checkpoint(statusCtx)
				if rows < tc.checkpointRows || tc.checkpointRows == 0 && rows != 0 {
					t.Fatalf("checkpoint has %d rows, want zero for WAL-only or at least %d", rows, tc.checkpointRows)
				}
			}
			queryParams := func(literal, limit string) url.Values {
				return url.Values{
					"start":    {fiveByteTimestamp(0).Format(checkpointJourneyMillis)},
					"end":      {fiveByteTimestamp(tc.end).Format(checkpointJourneyMillis)},
					"contains": {literal},
					"limit":    {limit},
				}
			}
			query := func(t *testing.T, params url.Values, more bool, ids ...int) (string, []byte) {
				t.Helper()
				queryCtx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				h, body := client.expectResponseContext(t, queryCtx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
				cursors := h.Values("Bog-Next-Cursor")
				if more && (len(cursors) != 1 || cursors[0] == "") || !more && len(cursors) != 0 {
					t.Fatalf("query %v returned cursor headers %q, want one = %t", params, cursors, more)
				}
				if len(ids) == 0 {
					if len(body) != 0 {
						t.Fatalf("absent literal %q returned %d bytes", params.Get("contains"), len(body))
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
					if !got[j].TS.Equal(want.TS) {
						t.Fatalf("result %d (fixture row %d) timestamp = %s, want %s", j, id, got[j].TS, want.TS)
					}
					if got[j].Line != want.Line {
						t.Fatalf("result %d differs from the exact line of fixture row %d", j, id)
					}
				}
				return h.Get("Bog-Next-Cursor"), body
			}
			hit, miss := "E502A", "E502B"
			if tc.commonSix {
				hit, miss = "E7142AX-retry", "E7142BX-retry"
			}
			checkQueries := func(phase string) {
				t.Helper()
				if !t.Run(phase, func(t *testing.T) {
					checkSelective := func(literal string, ids ...int) {
						t.Run(literal, func(t *testing.T) {
							params := queryParams(literal, "10")
							if !tc.commonSix {
								measureRawPruningLatency(t, literal, func() { query(t, params, false, ids...) })
								return
							}
							started := time.Now()
							query(t, params, false, ids...)
							t.Logf("%q full-response latency: %s", literal, time.Since(started))
						})
					}
					checkSelective(hit, tc.rare...)
					checkSelective(miss)
					if tc.commonSix {
						checkSelective("E7142AX", tc.rare...)
						checkSelective("E7142BX")
						params := queryParams(hit, "1")
						params.Set("page", "1")
						cursor, _ := query(t, params, true, tc.rare[0])
						params.Del("page")
						params.Set("cursor", cursor)
						_, terminal := query(t, params, false, tc.rare[1])
						if _, replay := query(t, params, false, tc.rare[1]); !bytes.Equal(replay, terminal) {
							t.Fatal("terminal cursor replay changed response bytes")
						}
					}
					broad := "E502"
					if tc.commonSix {
						broad = "E7142A"
					}
					params := queryParams(broad, "1")
					params.Set("page", "1")
					expectRawPruningWorkExhaustion(t, client, ctx, params)
				}) {
					t.FailNow()
				}
			}

			p := start()
			ingest(p, 0, tc.total)
			if tc.checkpointRows != 0 {
				publishStarted := time.Now()
				publishCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				defer cancel()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for rows := checkpoint(publishCtx); ; rows = checkpoint(publishCtx) {
					if rows >= tc.checkpointRows {
						t.Logf("checkpoint published %d rows within %s of final acknowledgment", rows, time.Since(publishStarted))
						break
					}
					select {
					case <-tick.C:
					case <-publishCtx.Done():
						t.Fatalf("wait for checkpoint: %v", publishCtx.Err())
					}
				}
				cancel()
			} else if !tc.commonSix {
				checkCheckpoint()
				params := queryParams(hit, "1")
				params.Set("page", "1")
				cursor, _ := query(t, params, true, 1024)
				ingest(p, tc.total, tc.total+1)
				params.Del("page")
				params.Set("cursor", cursor)
				_, terminal := query(t, params, false, 12287)
				if _, replay := query(t, params, false, 12287); !bytes.Equal(replay, terminal) {
					t.Fatal("terminal cursor replay changed response bytes")
				}
			}
			checkCheckpoint()
			checkQueries("before restart")
			checkCheckpointProcessMemory(t, p)
			if tc.checkpointRows == 0 {
				started := time.Now()
				err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("expected SIGKILL exit, got %v\n%s", err, p.logs.String())
				}
				t.Logf("SIGKILL exit and reaped in %s", time.Since(started))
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

func incidentCodeFixtureLine(i int, rare, commonSix bool) string {
	line := make([]byte, 0, 1024)
	switch i % 3 {
	case 0:
		line = fmt.Appendf(line, "app WARN req=%d elapsed_ms=%d", i, i%503)
	case 1:
		line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i)
	case 2:
		if commonSix {
			line = fmt.Appendf(line, "kernel WARN dev=vd%d sector=%d", i%8, i)
		} else {
			line = fmt.Appendf(line, "kernel WARN dev=vd%d block=%d", i%8, i)
		}
	}
	if commonSix {
		line = append(line, " E7142A-cancel F7142AX-retry E7142B-cancel F7142BX-retry"...)
		if rare {
			line = append(line, " E7142AX-retry"...)
		}
	} else {
		code := [...]string{"E502C", "F502A", "F502B"}[i%3]
		if rare {
			code = "E502A"
		}
		line = append(line, " code="...)
		line = append(line, code...)
	}
	for j := 0; len(line) < 980; j++ {
		line = fmt.Appendf(line, " hop=%d peer=10.0.0.%d route=/svc/%d", j, 1+(i+j)%61, (i+j)%31)
	}
	return string(line[:980])
}
