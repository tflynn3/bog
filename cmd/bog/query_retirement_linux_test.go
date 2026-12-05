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
	stored, release := make(chan struct{}), make(chan struct{})
	objects := &archiveObjectServer{
		t: t, objects: make(map[string][]byte), requestedRanges: make(map[string]map[string]bool),
		holdReply: release, stored: stored,
	}
	server := httptest.NewServer(objects)
	// Register before starting Bog so failure cleanup reaps the client before
	// the object server waits for in-flight requests to finish.
	t.Cleanup(server.Close)
	releasePUT := sync.OnceFunc(func() { close(release) })
	defer releasePUT()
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
	const firstCheckpoint = "first covering checkpoint"
	status := waitArchiveCheckpoint(t, ctx, client, uint64(len(rows)), 15*time.Second)
	// Use the first complete du even if maintenance changes the allocation
	// before the stat walk finishes.
	baseline := sampleArchiveAllocation(t, ctx, dir, firstCheckpoint, 3*time.Second, nil)
	runs := traceArchiveCheckpoint(t, dir, firstCheckpoint, status).Segments
	covered := localArchiveFiles(baseline, runs)
	for _, run := range runs {
		if covered[run.Name].blocks == 0 {
			t.Fatalf("checkpoint run %s is missing or unallocated", run.Name)
		}
	}
	if baseline.du <= 0 {
		t.Fatalf("invalid checkpoint baseline: %d bytes", baseline.du)
	}
	logRetirementAllocation(t, firstCheckpoint, baseline, runs)
	samplePinned := func(phase string) int64 {
		t.Helper()
		sample := sampleArchiveAllocation(t, ctx, dir, phase, 3*time.Second, nil)
		logRetirementAllocation(t, phase, sample, runs)
		if got := localArchiveFiles(sample, runs); !maps.Equal(covered, got) {
			t.Errorf("%s: covered inodes changed: checkpoint %+v, current %+v", phase, covered, got)
		}
		return sample.du
	}

	const limit = 1000
	filter := remoteArchiveBounds(stamp, cutoff.AddDate(0, 0, 1)) + "&limit=1000"
	token := requireRetirementPage(t, ctx, client, "/query?page=1&"+filter, true, rows[:limit]...)
	streamClient := client
	streamClient.http = &http.Client{Transport: client.http.Transport}
	t.Cleanup(streamClient.http.CloseIdleConnections)
	tail := openRemoteArchiveTail(t, ctx, streamClient)
	samplePinned("before offload")

	offload, finishOffload := context.WithTimeout(ctx, 20*time.Second)
	req, err := http.NewRequestWithContext(offload, http.MethodPost, client.base+remoteArchiveOffloadPath(cutoff), nil)
	if err != nil {
		finishOffload()
		t.Fatal(err)
	}
	done := make(chan struct{})
	defer func() {
		finishOffload()
		<-done
	}()
	var offloadStatus int
	var body []byte
	var offloadErr error
	go func() {
		defer close(done)
		resp, err := streamClient.http.Do(req)
		if err != nil {
			offloadErr = err
			return
		}
		offloadStatus = resp.StatusCode
		body, err = io.ReadAll(resp.Body)
		offloadErr = errors.Join(err, resp.Body.Close())
	}()
	select {
	case <-stored:
	case <-done:
		t.Fatalf("offload ended before the first PUT was held: status %d, body %q, error %v", offloadStatus, body, offloadErr)
	case <-offload.Done():
		t.Fatal("offload did not reach the first PUT")
	}
	samplePinned("held PUT before hot ingest")
	hot := store.Row{TS: cutoff, Line: "hot"}
	ingestStarted := time.Now()
	ingestArchiveTestRow(t, ctx, client, hot)
	ack := time.Now()
	tail(hot)
	t.Logf("held PUT: hot ACK after %s, SSE read %s after ACK", ack.Sub(ingestStarted), time.Since(ack))
	samplePinned("held PUT after hot ACK and SSE")
	if got := objects.counts(); got != (archiveObjectCounts{count: 1, puts: 1}) {
		t.Fatalf("while the first PUT reply was held: S3 traffic %+v, want one stored PUT and no range reads", got)
	}
	select {
	case <-done:
		t.Fatalf("offload ended while the first PUT reply was held: status %d, body %q, error %v", offloadStatus, body, offloadErr)
	default:
	}
	releasePUT()
	select {
	case <-done:
		requireCheckpointOK(t, offloadErr)
		if offloadStatus != http.StatusOK {
			t.Fatalf("offload returned %d: %s", offloadStatus, body)
		}
	case <-offload.Done():
		t.Fatal("offload did not finish after the PUT reply")
	}
	checkArchiveReceipt(t, body, history.ArchiveReceipt{NewRows: uint64(len(rows)), ArchivedRows: uint64(len(rows))})
	objects.requireVerifiedRuns(runs)
	objectCounts := objects.counts()
	terminalOffset := (len(rows) - 1) / limit * limit
	for offset := limit; offset < terminalOffset; offset += limit {
		path := "/query?cursor=" + url.QueryEscape(token) + "&" + filter
		token = requireRetirementPage(t, ctx, client, path, true, rows[offset:offset+limit]...)
	}
	terminal := "/query?cursor=" + url.QueryEscape(token) + "&" + filter
	readTerminal := func() []byte {
		t.Helper()
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, terminal, "", http.StatusOK)
		if len(header.Values("Bog-Next-Cursor")) != 0 {
			t.Fatalf("terminal page issued a cursor: %v", header.Values("Bog-Next-Cursor"))
		}
		return body
	}
	terminalBody := readTerminal()
	requireRawEventRows(t, bytes.NewReader(terminalBody), rows[terminalOffset:])
	terminalBytes := samplePinned("after terminal page")
	if replay := readTerminal(); !bytes.Equal(replay, terminalBody) {
		t.Fatal("terminal replay changed the response bytes")
	}
	replayBytes := samplePinned("after terminal replay")
	if 4*min(terminalBytes, replayBytes) < baseline.du {
		t.Errorf("pinned allocation below 25%% of first checkpoint: baseline %d bytes, terminal %d bytes, replay %d bytes",
			baseline.du, terminalBytes, replayBytes)
	}
	if got := objects.counts(); got != objectCounts {
		t.Fatalf("pinned cursor accessed S3: before %+v, after %+v", objectCounts, got)
	}
	retire := "/query?cursor=" + url.QueryEscape(token)
	requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
	const afterDelete = "after cursor DELETE"
	retired := sampleArchiveAllocation(t, ctx, dir, afterDelete, 8*time.Second, func(sample archiveAllocationSample) bool {
		return sample.du == sample.statBytes && 4*sample.du < baseline.du && len(localArchiveFiles(sample, runs)) == 0
	})
	logRetirementAllocation(t, afterDelete, retired, runs)
	requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
	requireRetirementResponse(t, ctx, client, http.MethodGet, terminal, http.StatusGone, "query capture expired\n")
	stopArchiveCheck(t, p)
}

type retirementRun struct {
	device, inode uint64
	blocks        int64 // Linux st_blocks counts 512-byte units.
}

func logRetirementAllocation(t *testing.T, phase string, sample archiveAllocationSample, runs []checkpoint.Segment) {
	t.Helper()
	local := localArchiveFiles(sample, runs)
	var runBlocks, localSidecarBlocks, remoteSidecarBlocks int64
	for _, run := range runs {
		runBlocks += local[run.Name].blocks
	}
	for _, file := range local {
		localSidecarBlocks += file.blocks
	}
	localSidecarBlocks -= runBlocks
	for name, file := range sample.files {
		if _, _, ok := strings.Cut(name, ".remote-search-"); ok {
			remoteSidecarBlocks += file.blocks
		}
	}
	ordinary := make(map[string]retirementRun)
	var ordinaryBlocks int64
	for _, name := range []string{"bog.wal", "bog.commit"} {
		if file, ok := sample.files[name]; ok {
			ordinary[name] = file
			ordinaryBlocks += file.blocks
		}
	}
	attributed := 512 * (runBlocks + localSidecarBlocks + remoteSidecarBlocks + ordinaryBlocks)
	t.Logf("%s: covered run blocks %d, local sidecar blocks %d, remote index blocks %d, ordinary WAL blocks %d, other allocated bytes %d",
		phase, runBlocks, localSidecarBlocks, remoteSidecarBlocks, ordinaryBlocks, sample.statBytes-attributed)
	t.Logf("%s: covered runs and local sidecars %+v, ordinary WAL %+v", phase, local, ordinary)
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
