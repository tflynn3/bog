package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestQueryRetirementOnDefaultServer(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	if err := os.Unsetenv("BOG_CAPACITY_CONTROL"); err != nil {
		t.Fatal(err)
	}

	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	start := func(t *testing.T, ctx context.Context, dir string, addr *net.TCPAddr, client serviceClient) func() {
		t.Helper()
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		client.http.Timeout = 2 * time.Second
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "")
		stopAttempted := false
		stop := func() {
			t.Helper()
			if stopAttempted || p.reaped {
				return
			}
			stopAttempted = true
			if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
				t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
			}
		}
		t.Cleanup(stop)
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return stop
	}
	row := func(second int, line string) store.Row {
		return store.Row{TS: time.Date(2026, 1, 2, 0, 0, second, 0, time.UTC), Line: line}
	}
	ingest := func(t *testing.T, ctx context.Context, client serviceClient, rows ...store.Row) {
		t.Helper()
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, rows)), http.StatusNoContent)
	}

	// Reserve time to stop and reap the child after the last request.
	const cleanupBudget = 6 * time.Second
	t.Run("isolated captures and restart", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second-cleanupBudget)
		defer cancel()
		dir := privateDataDir(t)
		addr, client := startupTestAddress(t)
		stop := start(t, ctx, dir, addr, client)
		a := row(3, "checkout completed id=A7 path=/orders/7")
		b := row(1, "checkout queued id=A7")
		c := row(2, "sshd failed user=ana ip=192.0.2.9")
		d := row(3, "checkout timed out id=B9 path=/orders/9")
		e := row(2, "checkout retry id=A7 path=/orders/7")
		ingest(t, ctx, client, a, b, c, a, d)

		const bounds = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:10Z"
		const filter = bounds + "&contains=checkout"
		const opening = filter + "&page=1&limit=1"
		x := requireRetirementPage(t, ctx, client, opening, true, b)
		y := requireRetirementPage(t, ctx, client, opening, true, b)
		if x == y {
			t.Fatal("independent walks returned the same cursor")
		}
		requireRetirementResponse(t, ctx, client, http.MethodPost, "/_capacity/compaction?action=retire&cursor="+url.QueryEscape(y), http.StatusNotFound, "404 page not found\n")
		ingest(t, ctx, client, e)

		for _, path := range []string{
			"/query",
			"/query?cursor=",
			bounds,
			filter,
			"/query?cursor=bad",
			filter + "&cursor=bad",
		} {
			requireRetirementResponse(t, ctx, client, http.MethodDelete, path, http.StatusBadRequest, "invalid cursor\n")
		}
		for range 2 {
			requireRetirementResponse(t, ctx, client, http.MethodDelete, "/query?cursor="+url.QueryEscape(x), http.StatusNoContent, "")
		}
		const resume = filter + "&limit=10&cursor="
		requireRetirementResponse(t, ctx, client, http.MethodGet, resume+url.QueryEscape(x), http.StatusGone, "query capture expired\n")
		requireRetirementPage(t, ctx, client, resume+url.QueryEscape(y), false, a, a, d)
		header, body := client.expectResponseContext(t, ctx, http.MethodDelete, "/events?cursor="+url.QueryEscape(y), "", http.StatusMethodNotAllowed)
		if header.Get("Allow") != http.MethodGet || len(body) != 0 {
			t.Fatalf("DELETE /events: Allow = %q, body = %q", header.Get("Allow"), body)
		}
		stop()

		start(t, ctx, dir, addr, client)
		for _, path := range []string{"/query?cursor=", filter + "&cursor="} {
			requireRetirementResponse(t, ctx, client, http.MethodDelete, path+url.QueryEscape(y), http.StatusBadRequest, "invalid cursor\n")
		}
		requireRetirementPage(t, ctx, client, filter+"&page=1&limit=10", false, b, e, a, a, d)
	})

	t.Run("ordinary search at capacity and retirement frees one slot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second-cleanupBudget)
		defer cancel()
		addr, client := startupTestAddress(t)
		start(t, ctx, privateDataDir(t), addr, client)
		a := row(1, "app checkout queued id=A1")
		b := row(2, "app checkout complete id=A2")
		backfill := row(1, "app checkout retry id=A3")
		ingest(t, ctx, client, b, a, b, row(0, "app CHECKOUT queued id=A0"), row(4, "app checkout complete id=A4"))

		const filter = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z&contains=checkout"
		const opening = filter + "&page=1&limit=1"
		const resume = filter + "&limit=10&cursor="
		var original [64]string
		issued := make(map[string]bool, len(original)+1)
		open := func() string {
			t.Helper()
			cursor := requireRetirementPage(t, ctx, client, opening, true, a)
			if issued[cursor] {
				t.Fatal("opening returned a duplicate cursor")
			}
			issued[cursor] = true
			return cursor
		}
		exhausted := func() {
			t.Helper()
			requireRetirementResponse(t, ctx, client, http.MethodGet, opening, http.StatusServiceUnavailable, "query capacity exhausted\n")
		}
		for i := range original {
			original[i] = open()
		}
		exhausted()
		ingest(t, ctx, client, backfill)
		requireRetirementPage(t, ctx, client, filter+"&limit=10", false, a, backfill, b, b)
		for range 2 {
			requireRetirementPage(t, ctx, client, resume+url.QueryEscape(original[0]), false, b, b)
		}
		exhausted()

		retire := "/query?cursor=" + url.QueryEscape(original[0])
		requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
		replacement := open()
		exhausted()
		requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
		exhausted()
		requireRetirementResponse(t, ctx, client, http.MethodGet, resume+url.QueryEscape(original[0]), http.StatusGone, "query capture expired\n")
		requireRetirementPage(t, ctx, client, resume+url.QueryEscape(original[1]), false, b, b)
		requireRetirementPage(t, ctx, client, resume+url.QueryEscape(replacement), false, backfill, b, b)
		header, body := client.expectResponseContext(t, ctx, http.MethodPut, "/query", "", http.StatusMethodNotAllowed)
		if header.Get("Allow") != "GET, DELETE" || len(body) != 0 {
			t.Fatalf("PUT /query: Allow = %q, body = %q", header.Get("Allow"), body)
		}
	})

	t.Run("opt-in retirement shares the issuing API", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second-cleanupBudget)
		defer cancel()
		t.Setenv("BOG_CAPACITY_CONTROL", "1")
		addr, client := startupTestAddress(t)
		start(t, ctx, privateDataDir(t), addr, client)
		a := row(1, "opening row")
		ingest(t, ctx, client, a, row(2, "terminal row"))

		const bounds = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z"
		cursor := url.QueryEscape(requireRetirementPage(t, ctx, client, bounds+"&page=1&limit=1", true, a))
		const control = "/_capacity/compaction?action=retire"
		header, body := client.expectResponseContext(t, ctx, http.MethodDelete, control+"&cursor="+cursor, "", http.StatusMethodNotAllowed)
		if header.Get("Allow") != http.MethodPost || len(body) != 0 {
			t.Fatalf("DELETE %s: Allow = %q, body = %q", control, header.Get("Allow"), body)
		}
		requireRetirementResponse(t, ctx, client, http.MethodPost, control, http.StatusBadRequest, "invalid cursor\n")
		requireRetirementResponse(t, ctx, client, http.MethodPost, control+"&cursor="+cursor, http.StatusNoContent, "")
		requireRetirementResponse(t, ctx, client, http.MethodDelete, "/query?cursor="+cursor, http.StatusNoContent, "")
		requireRetirementResponse(t, ctx, client, http.MethodGet, bounds+"&cursor="+cursor, http.StatusGone, "query capture expired\n")
	})
}

func TestRetainedViewRetirement(t *testing.T) {
	for _, tc := range []struct {
		name        string
		retireFirst bool
	}{
		{name: "retire after readers finish"},
		{name: "retire while readers are admitted", retireFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			s, err := openRetained(privateDataDir(t))
			requireCheckpointOK(t, err)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				requireCheckpointOK(t, s.close(ctx))
			})
			rows := checkpointTestRows(2)
			requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
			req := httpapi.PageRequest{
				Filter: httpapi.PageFilter{Start: rows[0].TS, End: rows[1].TS.Add(time.Second)},
				Limit:  1, Snapshot: true,
			}
			page, err := s.Page(ctx, req, store.NewQueryWork(ctx, 1<<30))
			requireCheckpointOK(t, err)
			t.Cleanup(func() { requireCheckpointOK(t, s.Release(page.Capture)) })
			if page.Capture == "" || !page.More || len(page.Rows) != 1 || page.Rows[0].Row != rows[0] {
				t.Fatalf("opening page = %+v", page)
			}
			req.Capture, req.After = page.Capture, page.Rows[0].Position
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
			old := s.retired[0]
			select {
			case <-s.wake: // Discard any append notification.
			default:
			}
			assertPins := func(held bool) {
				t.Helper()
				var want uint64
				if held {
					want = 1
				}
				if got := s.budget.Usage().InUse[checkpoint.LiveCaptures]; got != want ||
					drained(old.generation.Drained) == held || drained(old.tail.Drained) == held {
					t.Fatalf("held = %t, live captures = %d, catalog drained = %t, WAL drained = %t",
						held, got, drained(old.generation.Drained), drained(old.tail.Drained))
				}
			}
			assertHeld := func() {
				t.Helper()
				assertPins(true)
				select {
				case <-s.wake:
					t.Fatal("reclamation woke before final pin release")
				default:
				}
			}
			retire := func() {
				t.Helper()
				requireCheckpointOK(t, s.Release(page.Capture))
				requireCheckpointOK(t, s.Release(page.Capture))
				if _, err := s.Page(ctx, req, store.NewQueryWork(ctx, 1<<30)); !errors.Is(err, httpapi.ErrCaptureExpired) {
					t.Fatalf("resume after retirement: %v", err)
				}
			}

			type readResult struct {
				page httpapi.PageResult
				err  error
			}
			var group sync.WaitGroup
			defer func() {
				cancel()
				group.Wait()
			}()
			startRead := func() func() {
				t.Helper()
				entered, proceed := make(chan struct{}), make(chan struct{})
				done := make(chan readResult, 1)
				read := req
				// Hold the scan just after the retained adapter admits it.
				read.GrowScan = func(uint64) error {
					close(entered)
					select {
					case <-proceed:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				group.Go(func() {
					page, err := s.Page(ctx, read, store.NewQueryWork(ctx, 1<<30))
					done <- readResult{page, err}
				})
				select {
				case <-entered:
				case got := <-done:
					t.Fatalf("reader returned before admission: %+v", got)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				return func() {
					t.Helper()
					close(proceed)
					select {
					case got := <-done:
						requireCheckpointOK(t, got.err)
						if got.page.More || len(got.page.Rows) != 1 || got.page.Rows[0].Row != rows[1] {
							t.Fatalf("terminal page = %+v", got.page)
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
			}
			first, last := startRead(), startRead()
			if tc.retireFirst {
				retire()
			}
			first()
			assertHeld()
			last()
			if !tc.retireFirst {
				assertHeld()
				retire()
			}
			select {
			case <-s.wake:
				assertPins(false)
			default:
				t.Fatal("final pin release did not wake reclamation")
			}
			requireCheckpointOK(t, s.Release(page.Capture))
			select {
			case <-s.wake:
				t.Fatal("repeated retirement woke reclamation again")
			default:
			}
		})
	}
}

func TestArchiveCursorRetainsCoveredRunInodes(t *testing.T) {
	setRemoteArchiveTestEnv(t)
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	objects := &archiveObjectServer{t: t, objects: make(map[string][]byte)}
	server := httptest.NewServer(objects)
	// Register before starting Bog so failure cleanup reaps the client before
	// the object server waits for in-flight requests to finish.
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	addr, client := startupTestAddress(t)
	client.http.Timeout = 3 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
		"-archive-url", server.URL+"/logs/test")
	boot, finishBoot := context.WithTimeout(ctx, 5*time.Second)
	defer finishBoot()
	waitForCrashTestHealth(t, boot, client, p, addr.Port)
	finishBoot()

	stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	cutoff := stamp.AddDate(0, 0, 1)
	rows := make([]store.Row, 16_384)
	for i := range rows {
		hash := sha256.Sum256([]byte(strconv.Itoa(i)))
		var line string
		switch i % 3 {
		case 0:
			line = fmt.Sprintf("svc=api trace=%x path=/orders/%d", hash, i)
		case 1:
			line = fmt.Sprintf(`192.0.2.7 - - [02/Jan/2026:00:00:00 +0000] "GET /v1/%x HTTP/1.1" 200 %d`, hash, i)
		case 2:
			line = fmt.Sprintf("Jan 2 00:00:00 edge kernel: retry device %x block %d", hash, i)
		}
		rows[i] = store.Row{TS: stamp.Add(time.Duration(i) * time.Millisecond), Line: line}
	}
	for batch := range slices.Chunk(rows, 512) {
		_, body := client.expectResponseContext(t, ctx, http.MethodPost, "/ingest",
			string(encodePackedJourneyBatch(batch)), http.StatusNoContent)
		if len(body) != 0 {
			t.Fatalf("ingest returned a nonempty 204: %q", body)
		}
	}
	status := waitArchiveCheckpoint(t, ctx, client, uint64(len(rows)), 15*time.Second)
	covered := make(map[string]struct{})
	entries, err := os.ReadDir(dir)
	requireCheckpointOK(t, err)
	// This fresh database has no earlier immutable history. Exclude the
	// same-prefix derived files when enumerating the selected run names.
	const segmentPrefix = "bog-segment-"
	for _, entry := range entries {
		name := entry.Name()
		if suffix, ok := strings.CutPrefix(name, segmentPrefix); ok && len(suffix) == 32 &&
			strings.Trim(suffix, "0123456789abcdef") == "" {
			covered[name] = struct{}{}
		}
	}
	if _, ok := covered[status.OldestArchiveID]; !ok || uint64(len(covered)) != status.ArchiveCount {
		t.Fatalf("observed runs %v disagree with /checkpointz %+v", covered, status)
	}
	initial := waitRetirementAllocation(t, ctx, dir, covered, "checkpoint visible", 3*time.Second, nil)
	// The first status receipt can precede reclamation of the ordinary WAL.
	// Record it separately so a transient WAL cannot be mistaken for run loss.
	settling, finishSettling := context.WithTimeout(ctx, 3*time.Second)
	defer finishSettling()
	waitPackedCondition(t, settling, func() bool {
		return archiveCheckStatus(t, settling, client).OrdinaryWALRetired
	})
	baseline := waitRetirementAllocation(t, ctx, dir, covered, "before offload", 3*time.Second, nil)
	if len(baseline.runs) != len(covered) || !maps.Equal(initial.runs, baseline.runs) {
		t.Fatalf("covered runs changed before offload: initial %v, baseline %v", initial.runs, baseline.runs)
	}

	const limit = 1000
	filter := remoteArchiveBounds(stamp, cutoff.AddDate(0, 0, 1)) + "&limit=1000"
	token := requireRetirementPage(t, ctx, client, "/query?page=1&"+filter, true, rows[:limit]...)
	offload, finishOffload := context.WithTimeout(ctx, 20*time.Second)
	defer finishOffload()
	offloadClient := client
	offloadClient.http = &http.Client{Transport: client.http.Transport}
	_, body := offloadClient.expectResponseContext(t, offload, http.MethodPost, remoteArchiveOffloadPath(cutoff), "", http.StatusOK)
	checkArchiveReceipt(t, body, history.ArchiveReceipt{NewRows: uint64(len(rows)), ArchivedRows: uint64(len(rows))})
	objectCounts := objects.counts()
	var terminal string
	var terminalRows []store.Row
	for offset := limit; offset < len(rows); offset += limit {
		path := "/query?cursor=" + url.QueryEscape(token) + "&" + filter
		end := min(offset+limit, len(rows))
		next := requireRetirementPage(t, ctx, client, path, end < len(rows), rows[offset:end]...)
		if next == "" {
			terminal, terminalRows = path, rows[offset:end]
		} else {
			token = next
		}
	}
	pinned := waitRetirementAllocation(t, ctx, dir, covered, "after terminal page", 3*time.Second, nil)
	if !maps.Equal(baseline.runs, pinned.runs) || 4*pinned.total < baseline.total {
		t.Fatalf("terminal page changed the pinned runs or allocation: baseline %+v, terminal %+v", baseline, pinned)
	}
	if 4*pinned.total < initial.total {
		t.Logf("25%% of the first checkpoint sample exceeds pinned allocation with every covered inode intact: initial %d, pinned %d",
			initial.total, pinned.total)
	}
	requireRetirementPage(t, ctx, client, terminal, false, terminalRows...)
	if got := objects.counts(); got != objectCounts {
		t.Fatalf("pinned cursor accessed S3: before %+v, after %+v", objectCounts, got)
	}
	retire := "/query?cursor=" + url.QueryEscape(token)
	requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
	waitRetirementAllocation(t, ctx, dir, covered, "after cursor DELETE", 8*time.Second, func(sample retirementAllocation) bool {
		return len(sample.runs) == 0 && 4*sample.total < baseline.total
	})
	requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
	requireRetirementResponse(t, ctx, client, http.MethodGet, terminal, http.StatusGone, "query capture expired\n")
	stopArchiveCheck(t, p)
}

type retirementRun struct {
	device, inode uint64
	blocks        int64 // Linux st_blocks counts 512-byte units.
}

type retirementAllocation struct {
	total int64
	runs  map[string]retirementRun
}

func waitRetirementAllocation(t *testing.T, ctx context.Context, dir string, covered map[string]struct{}, phase string,
	timeout time.Duration, accept func(retirementAllocation) bool,
) retirementAllocation {
	t.Helper()
	names := slices.Sorted(maps.Keys(covered))
	var sample retirementAllocation
	waitArchiveAllocation(t, ctx, dir, phase, timeout, func(total int64) bool {
		sample = retirementAllocation{total: total, runs: make(map[string]retirementRun, len(names))}
		for _, name := range names {
			info, statErr := os.Lstat(filepath.Join(dir, name))
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			requireCheckpointOK(t, statErr)
			if !info.Mode().IsRegular() {
				t.Fatalf("covered run %s is not a regular file", name)
			}
			stat := info.Sys().(*syscall.Stat_t)
			sample.runs[name] = retirementRun{device: uint64(stat.Dev), inode: stat.Ino, blocks: stat.Blocks}
		}
		return accept == nil || accept(sample)
	})
	for _, name := range names {
		if run, ok := sample.runs[name]; ok {
			t.Logf("%s: run %s device %d inode %d blocks %d", phase, name, run.device, run.inode, run.blocks)
		} else {
			t.Logf("%s: run %s reclaimed", phase, name)
		}
	}
	return sample
}

func TestCheckpointOrdinaryQueriesAtCaptureCapacity(t *testing.T) {
	const walks, readers, batchSize = 64, 8, 128
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})

	rows := make([]store.Row, readers*batchSize)
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	stamp := func(i int) time.Time { return start.Add(time.Duration(i) * time.Second) }
	for i := range rows {
		rows[i] = store.Row{TS: stamp(i), Line: fmt.Sprintf("app checkout id=%d %s", i, strings.Repeat(" ", 440))}
	}
	for i := 0; i < len(rows); i += batchSize {
		batch := rows[i : i+batchSize]
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, batch), batch))
	}
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
	if s.current.Boundary.NextOrdinal != uint64(len(rows)) {
		t.Fatalf("checkpoint covers %d rows, want %d", s.current.Boundary.NextOrdinal, len(rows))
	}

	// Hold a view acquired by the same path as compaction.
	s.mu.Lock()
	maintenance, err := s.pinLocked(ctx)
	s.mu.Unlock()
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, maintenance.close()) })
	config, err := parseFlags([]string{"-query-concurrency", "8"}, io.Discard)
	requireCheckpointOK(t, err)
	probe, err := s.root.Open(".")
	requireCheckpointOK(t, err)
	h, api := newReadyHandler(ctx, config, s, probe, false)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, errors.Join(api.Close(ctx), probe.Close()))
	})
	query := func(from, to, limit int) string {
		return fmt.Sprintf("/query?start=%s&end=%s&limit=%d", stamp(from).Format(time.RFC3339), stamp(to).Format(time.RFC3339), limit)
	}
	request := func(path string) *http.Request {
		return httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	}
	opening := query(0, 2, 1) + "&page=1"
	issued := make(map[string]bool, walks)
	for range walks {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, request(opening))
		cursor := w.Header().Get("Bog-Next-Cursor")
		if w.Code != http.StatusOK || cursor == "" || issued[cursor] {
			t.Fatalf("opening: status=%d cursor=%q body=%q", w.Code, cursor, w.Body)
		}
		issued[cursor] = true
	}
	assertPins := func(t *testing.T, want uint64) {
		t.Helper()
		if got := s.budget.Usage().InUse[checkpoint.LiveCaptures]; got != want {
			t.Fatalf("live storage captures = %d, want %d", got, want)
		}
	}
	assertPins(t, walks+1)

	for _, tc := range []struct {
		name        string
		cancelFirst bool
	}{{"cancel one delivery", true}, {"complete all deliveries", false}} {
		t.Run(tc.name, func(t *testing.T) {
			proceed := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(proceed) })
			firstCtx, cancelFirst := context.WithCancel(ctx)
			var group sync.WaitGroup
			defer func() {
				cancelFirst()
				unblock()
				group.Wait()
			}()
			var writers [readers]*checkpointQueryWriter
			for i := range writers {
				req := request(query(i*batchSize, (i+1)*batchSize, batchSize))
				if i == 0 {
					req = req.WithContext(firstCtx)
				}
				w := &checkpointQueryWriter{
					ResponseRecorder: httptest.NewRecorder(), ctx: req.Context(),
					entered: make(chan struct{}), proceed: proceed, done: make(chan struct{}),
				}
				writers[i] = w
				group.Go(func() {
					defer close(w.done)
					h.ServeHTTP(w, req)
				})
			}
			for i, w := range writers {
				select {
				case <-w.entered:
				case <-w.done:
					t.Fatalf("reader %d returned early: %d %q", i, w.Code, w.Body)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			assertPins(t, walks+1+readers)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, request(query(0, batchSize, batchSize)))
			if w.Code != http.StatusServiceUnavailable || w.Body.String() != "query capacity exhausted\n" {
				t.Fatalf("ninth reader: %d %q", w.Code, w.Body)
			}
			if tc.cancelFirst {
				cancelFirst()
				select {
				case <-writers[0].done:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				assertPins(t, walks+readers)
			}
			unblock()
			group.Wait()
			assertPins(t, walks+1)
			for i, w := range writers {
				if w.Code != http.StatusOK || len(w.Header().Values("Bog-Next-Cursor")) != 0 {
					t.Fatalf("reader %d: status=%d headers=%v", i, w.Code, w.Header())
				}
				if i == 0 && tc.cancelFirst {
					if w.Body.Len() != 0 {
						t.Fatal("cancelled delivery wrote a body")
					}
					continue
				}
				requireRawEventRows(t, w.Body, rows[i*batchSize:(i+1)*batchSize])
			}
		})
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, request(opening))
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != "query capacity exhausted\n" || len(w.Header().Values("Bog-Next-Cursor")) != 0 {
		t.Fatalf("65th opening: status=%d headers=%v body=%q", w.Code, w.Header(), w.Body)
	}
}

type checkpointQueryWriter struct {
	*httptest.ResponseRecorder
	ctx     context.Context
	entered chan struct{}
	proceed <-chan struct{}
	done    chan struct{}
	writing bool
}

func (w *checkpointQueryWriter) Write(p []byte) (int, error) {
	if w.Code != http.StatusOK {
		return w.ResponseRecorder.Write(p)
	}
	if !w.writing {
		w.writing = true
		close(w.entered)
		select {
		case <-w.proceed:
		case <-w.ctx.Done():
		}
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.ResponseRecorder.Write(p)
}

func requireRetirementPage(t *testing.T, ctx context.Context, client serviceClient, path string, more bool, want ...store.Row) string {
	t.Helper()
	header, body := client.expectResponseContext(t, ctx, http.MethodGet, path, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), want)
	cursor := header.Get("Bog-Next-Cursor")
	count := len(header.Values("Bog-Next-Cursor"))
	if (more && (cursor == "" || count != 1)) || (!more && count != 0) {
		t.Fatalf("GET %s: Bog-Next-Cursor = %q, want cursor present: %t", path, cursor, more)
	}
	return cursor
}

func requireRetirementResponse(t *testing.T, ctx context.Context, client serviceClient, method, path string, status int, want string) {
	t.Helper()
	header, body := client.expectResponseContext(t, ctx, method, path, "", status)
	if string(body) != want || len(header.Values("Bog-Next-Cursor")) != 0 {
		t.Fatalf("%s %s: body = %q, Bog-Next-Cursor = %q, want body %q and no cursor", method, path, body, header.Get("Bog-Next-Cursor"), want)
	}
}
