package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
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

	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	archiveBudgetRows   = 2_010_000
	archiveBudgetMarker = " odd=Å\t0X00ff "
)

type archiveBudgetPrefix struct {
	rows, referenceBytes, liveBytes int
	zstdBytes                       int64
}

// The frozen source byte counts match regular files with one LF per row and
// the tab spelled as backslash-t. The Zstd sizes use those files with 1.5.7
// and -19 -T1. The live fixture sends and checks the literal tab.
var archiveBudgetPrefixes = [...]archiveBudgetPrefix{
	{2_002_000, 210_046_785, 210_046_534, 25_277_307},
	{2_004_000, 210_256_268, 210_256_017, 25_302_480},
	{2_006_000, 210_466_001, 210_465_750, 25_327_863},
	{2_008_000, 210_675_362, 210_675_111, 25_353_217},
	{2_010_000, 210_884_720, 210_884_468, 25_378_397},
}

func archiveBudgetRow(i int, systemRows *int) store.Row {
	hash := func(n int) uint32 {
		sum := sha256.Sum256(strconv.AppendInt([]byte("bog-8.1:"), int64(n), 10))
		return binary.BigEndian.Uint32(sum[:4])
	}
	a, b, c := hash(i), hash(i+archiveBudgetRows), hash(i/4)
	j, sec := 7919*(i/20)%10000, i/3000%60
	ip := fmt.Sprintf("10.%d.%d.%d", a%16, a>>8%32, a>>16%256)
	var line string
	switch {
	case j < 2500:
		line = fmt.Sprintf("Jan  2 00:01:%02d edge%d sshd[%d]: %s %s for user%d from %s port %d ssh2", sec, b%128, i%32768, [...]string{"Accepted", "Failed"}[a%2], [...]string{"password", "publickey"}[b%2], c%512, ip, 1024+b%60000)
	case j < 5000:
		line = fmt.Sprintf(`%s - - [02/Jan/2026:00:01:%02d +0000] "%s /%s/t%d/obj%d?trace=%08x HTTP/1.1" %d %d`, ip, sec, [...]string{"GET", "POST", "HEAD"}[b%3], [...]string{"api", "assets", "admin"}[c%3], c%256, c%8192, c, [...]int{200, 304, 404, 503}[a%4], b%65536)
	case j < 6250:
		line = fmt.Sprintf("Jan  2 00:01:%02d host%d %s: %s job %08x for /var/%s/unit%d; elapsed=%dms", sec, b%128, [...]string{"systemd", "kernel", "cron"}[c%3], [...]string{"Scheduled", "Finished", "Retrying"}[a%3], c, [...]string{"run", "cache"}[b%2], c%1024, b%4096)
		(*systemRows)++
		if *systemRows%997 == 0 {
			line += archiveBudgetMarker
		}
	default:
		line = fmt.Sprintf("260102 0001%02d %d INFO dfs.DataNode: %s block blk_-%d src: /%s:%d dest: /10.0.%d.1:50010", sec, c%4096, [...]string{"Receiving", "Received", "Deleting"}[a%3], c, ip, 1024+b%60000, b%32)
	}
	return store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: line}
}

func TestArchiveBudgetFixtureSpelling(t *testing.T) {
	const system = "Jan  2 00:01:00 host100 cron: Retrying job b6f60a98 for /var/run/unit664; elapsed=3556ms"
	for _, tc := range []struct {
		name       string
		row, prior int
		line       string
	}{
		{"unmarked system row", 40, 995, system},
		{"marked system row", 40, 996, system + " odd=Å\t0X00ff "},
		{"plain HTTP quotes", 60, 997, `10.4.0.214 - - [02/Jan/2026:00:01:00 +0000] "POST /admin/t243/obj6131?trace=044717f3 HTTP/1.1" 200 60975`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := archiveBudgetRow(tc.row, &tc.prior)
			if row.Line != tc.line || row.TS != packedJourneyStart.Add(time.Duration(tc.row/3)*time.Millisecond) {
				t.Fatalf("fixture row = (%s, %q), want %q at millisecond %d", row.TS, row.Line, tc.line, tc.row/3)
			}
			decoded, err := store.Decode(encodePackedJourneyBatch([]store.Row{row}))
			requireCheckpointOK(t, err)
			if !slices.Equal(decoded, []store.Row{row}) {
				t.Fatalf("wire rows = %+v, want %+v", decoded, row)
			}
		})
	}
}

func TestRawScanReusesInterleavedArchiveRuns(t *testing.T) {
	setRemoteArchiveTestEnv(t)
	objects := &archiveObjectServer{t: t, objects: make(map[string][]byte)}
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg := config{
		dir: privateDataDir(t), archiveURL: server.URL + "/logs/test",
		maxResponseBytes: httpapi.DefaultQueryMaxResponseBytes,
		queryConcurrency: httpapi.DefaultQueryConcurrency, queryWorkBudget: defaultRetainedQueryWork,
	}
	open := func() (*retained, http.Handler, func()) {
		storage, err := openServingStorage(ctx, cfg, nil)
		requireCheckpointOK(t, err)
		s := storage.active
		probe, err := s.root.Open(".")
		requireCheckpointOK(t, err)
		handler, api := newStorageHandler(ctx, cfg, storage, probe, false)
		closeStorage := sync.OnceFunc(func() {
			s.stopMaintenance()
			drain, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			requireCheckpointOK(t, errors.Join(api.Close(drain), probe.Close(), s.close(drain)))
		})
		t.Cleanup(closeStorage)
		return s, handler, closeStorage
	}
	owner, handler, closeStorage := open()
	start := packedJourneyStart
	const ticks = 16
	end := start.Add(ticks * time.Millisecond)
	var retained []store.Row
	for run := range 2 {
		var rows []store.Row
		for i := range ticks {
			row := store.Row{TS: start.Add(time.Duration(i) * time.Millisecond),
				Line: fmt.Sprintf("  archive match run=%d ticket=%08x suffix=Å\t ", run, 0xabc000+i)}
			rows = append(rows, row, row)
		}
		retained = append(retained, rows...)
		requireCheckpointOK(t, owner.Append(encodePackedJourneyBatch(rows), rows))
		owner.maintenance.Lock()
		err := owner.compact(ctx, compactionJob{cutoff: uint64(len(retained))})
		owner.maintenance.Unlock()
		requireCheckpointOK(t, err)
	}
	late := store.Row{TS: start.Add(time.Millisecond), Line: "archive match late local"}
	outside := store.Row{TS: end, Line: "archive match upper bound"}
	local := []store.Row{outside, late}
	requireCheckpointOK(t, owner.Append(encodePackedJourneyBatch(local), local))
	want := append(slices.Clone(retained), late)
	slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	bounds := remoteArchiveBounds(start, end)
	filter := bounds + "&contains=" + url.QueryEscape("archive match")
	request := func(t *testing.T, h http.Handler, method, path string, status int) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequestWithContext(ctx, method, path, nil))
		if response.Code != status {
			t.Fatalf("%s %s: HTTP %d, want %d, body %q", method, path, response.Code, status, response.Body)
		}
		return response
	}
	openPath := "/query?page=1&limit=7&" + filter
	first := request(t, handler, http.MethodGet, openPath, http.StatusOK)
	requireRawEventRows(t, first.Body, want[:7])
	token := first.Header().Get("Bog-Next-Cursor")
	if token == "" {
		t.Fatal("opening page did not issue a cursor")
	}
	offload := request(t, handler, http.MethodPost, remoteArchiveOffloadPath(end), http.StatusOK)
	checkArchiveReceipt(t, offload.Body.Bytes(), history.ArchiveReceipt{NewRows: uint64(len(retained)), ArchivedRows: uint64(len(retained))})
	if got := objects.counts().count; got != 2 {
		t.Fatalf("stored %d objects, want two independent runs", got)
	}
	resumePath := "/query?cursor=" + url.QueryEscape(token) + "&limit=1000&" + filter
	reads := objects.counts().reads
	for range 2 {
		last := request(t, handler, http.MethodGet, resumePath, http.StatusOK)
		requireRawEventRows(t, last.Body, want[7:])
		if last.Header().Get("Bog-Next-Cursor") != "" {
			t.Fatal("terminal page issued a cursor")
		}
	}
	if got := objects.counts().reads - reads; got != 0 {
		t.Fatalf("pinned local replay fetched %d object ranges", got)
	}
	request(t, handler, http.MethodDelete, "/query?cursor="+url.QueryEscape(token), http.StatusNoContent)
	closeStorage()
	_, handler, _ = open()
	request(t, handler, http.MethodGet, resumePath, http.StatusBadRequest)

	for _, query := range []struct{ name, filter string }{{"unfiltered", bounds}, {"literal", filter}} {
		t.Run(query.name, func(t *testing.T) {
			// The small objects and their authenticated prefixes each fit
			// one range. Every fresh scan must fetch them again, once per run.
			for range 2 {
				reads := objects.counts().reads
				response := request(t, handler, http.MethodGet, "/query?"+query.filter, http.StatusOK)
				requireRawEventRows(t, response.Body, want)
				if got := objects.counts().reads - reads; got != 2 {
					t.Fatalf("query fetched %d object ranges, want one per run", got)
				}
			}
		})
	}
}

func TestPackedCheckpointArchiveAllocation(t *testing.T) {
	if os.Getenv("BOG_ARCHIVE_BUDGET_CHECK") != "1" {
		t.Skip("set BOG_ARCHIVE_BUDGET_CHECK=1 for the full allocation fixture")
	}
	const seedRows = 2_000_000
	executable := buildPackedBog(t, t.Context(), "../..")
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	var objects *archiveObjectServer
	flags := []string{"-ocsf=true"}
	maxRawP95 := time.Millisecond
	if os.Getenv("BOG_ARCHIVE_BUDGET_REMOTE") == "1" {
		setRemoteArchiveTestEnv(t)
		objects = &archiveObjectServer{t: t, objects: make(map[string][]byte)}
		server := httptest.NewServer(objects)
		t.Cleanup(server.Close)
		flags = append(flags, "-archive-url", server.URL+"/logs/test")
		// This variant measures remote witness latency. The local fixture
		// retains its existing 1 ms latency gate.
		maxRawP95 = 0
	}
	dir := privateDataDir(t)
	addr, reads := startupTestAddress(t)
	writes := newServiceClient(addr.String())
	for _, client := range []serviceClient{reads, writes} {
		client.http.Transport = &http.Transport{}
		client.http.Timeout = 3 * time.Second
		t.Cleanup(client.http.CloseIdleConnections)
	}
	launch := time.Now()
	ctx, cancel := context.WithDeadline(t.Context(), launch.Add(110*time.Second))
	defer cancel()
	p := startChildWithReapTimeout(t, time.Second, executable, dir, addr.String(), "", flags...)
	waitArchiveStartup(t, ctx, reads, p, addr.Port)

	var rows [1000]store.Row
	var firstWindow []store.Row
	var marked store.Row
	systemRows, originalBytes, referenceBytes := 0, 0, 0
	fill := func(first int) []store.Row {
		for i := range rows {
			rows[i] = archiveBudgetRow(first+i, &systemRows)
			lineBytes := len(rows[i].Line) + 1
			tabs := strings.Count(rows[i].Line, "\t")
			originalBytes += lineBytes
			referenceBytes += lineBytes + tabs
			if tabs > 0 && marked.TS.IsZero() {
				marked = rows[i]
			}
		}
		return rows[:]
	}
	for i := 0; i < seedRows; i += len(rows) {
		batch := fill(i)
		if i == 0 {
			firstWindow = slices.Clone(batch[:3])
		}
		writes.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(batch)), http.StatusNoContent)
	}
	t.Logf("seeded in %s", time.Since(launch))
	coverage, endCoverage := context.WithDeadline(ctx, launch.Add(95*time.Second))
	defer endCoverage()
	status := waitArchiveCoverage(t, coverage, reads, seedRows)
	endCoverage()
	t.Logf("covered in %s", time.Since(launch))
	if objects != nil {
		manifest := traceArchiveCheckpoint(t, dir, "seed coverage", status)
		cutoff := packedJourneyStart.Add(time.Duration(seedRows) * time.Millisecond)
		_, body := writes.expectResponseContext(t, ctx, http.MethodPost, remoteArchiveOffloadPath(cutoff), "", http.StatusOK)
		checkArchiveReceipt(t, body, history.ArchiveReceipt{NewRows: seedRows, ArchivedRows: seedRows})
		// Wait for the published remote placement to release all local
		// originals. The sample later counts both tiers and any live WAL.
		waitPackedCondition(t, ctx, func() bool {
			for _, run := range manifest.Segments {
				if _, err := os.Stat(filepath.Join(dir, run.Name)); !errors.Is(err, fs.ErrNotExist) {
					requireCheckpointOK(t, err)
					return false
				}
			}
			return true
		})
	}

	nextWrite := time.Now()
	var sampled time.Time
	for _, prefix := range archiveBudgetPrefixes {
		first := prefix.rows - 2*len(rows)
		waitArchiveWrite(t, ctx, nextWrite)
		odd := fill(first)
		writes.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(odd)), http.StatusNoContent)
		ack := time.Now()
		checkArchiveNextReceipt(t, sampled, ack)
		nextWrite = ack.Add(250 * time.Millisecond)
		stamp := odd[len(odd)-1].TS.Add(-time.Millisecond)
		liveWindow := make([]store.Row, 0, 3)
		for _, row := range odd {
			if row.TS.Equal(stamp) {
				liveWindow = append(liveWindow, row)
			}
		}
		var eventWindows [2][]store.Row
		var eventPaths [2]string
		if objects != nil {
			for _, row := range odd {
				// A batch can start partway through a tied timestamp.
				if !row.TS.After(odd[0].TS) {
					continue
				}
				event, ok := ingest.ProjectEvent(row.Line)
				if ok && event.ClassUID == 3002 && (len(eventWindows[1]) == 0 || row.TS.Equal(eventWindows[1][0].TS)) {
					eventWindows[1] = append(eventWindows[1], row)
				}
			}
			eventWindows[0] = firstWindow
			for i, w := range eventWindows {
				if len(w) == 0 {
					t.Fatalf("window %d has no SSH witnesses", i)
				}
				eventPaths[i] = "/events?class_uid=3002&" + remoteArchiveBounds(w[0].TS, w[0].TS.Add(time.Millisecond))
			}
		}
		even := fill(first + len(rows))
		next := string(encodePackedJourneyBatch(even))
		if originalBytes != prefix.liveBytes || referenceBytes != prefix.referenceBytes {
			t.Fatalf("%d rows: original and reference prefixes have %d and %d bytes, want %d and %d",
				prefix.rows, originalBytes, referenceBytes, prefix.liveBytes, prefix.referenceBytes)
		}
		windows := [2][]store.Row{firstWindow, liveWindow}
		paths := [2]string{}
		read := func(ctx context.Context, i int) time.Time {
			_, body := reads.expectResponseContext(t, ctx, http.MethodGet, paths[i], "", http.StatusOK)
			end := time.Now()
			got, err := store.Decode(body)
			requireCheckpointOK(t, err)
			if !slices.Equal(got, windows[i]) {
				t.Fatalf("window %d yielded %+v, want %+v", i, got, windows[i])
			}
			if objects != nil {
				_, body := reads.expectResponseContext(t, ctx, http.MethodGet, eventPaths[i], "", http.StatusOK)
				requireEventRows(t, bytes.NewReader(body), eventWindows[i]...)
			}
			return end
		}
		for i, w := range windows {
			params := url.Values{
				"start": {w[0].TS.Format(time.RFC3339Nano)},
				"end":   {w[0].TS.Add(time.Millisecond).Format(time.RFC3339Nano)},
			}
			paths[i] = "/query?" + params.Encode()
			read(ctx, i)
		}
		waitArchiveWrite(t, ctx, nextWrite)
		ack = measureArchiveReadOverlap(t, ctx, writes, next, windows, read, maxRawP95)
		nextWrite = ack.Add(250 * time.Millisecond)
		sampled = checkArchiveAllocation(t, ctx, dir, prefix, objects, ack)
		checkPackedVmHWM(t, p, 96<<10)

		// The overlapping append can omit its byte-gram summary. Query a
		// literal in the middle of the acknowledged frame to cover exact
		// scanning beyond the narrow timestamp suffix path.
		witness := even[len(even)/2]
		params := url.Values{
			"start":    {witness.TS.Format(time.RFC3339Nano)},
			"end":      {witness.TS.Add(time.Millisecond).Format(time.RFC3339Nano)},
			"contains": {witness.Line},
		}
		_, body := reads.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		got, err := store.Decode(body)
		requireCheckpointOK(t, err)
		var want []store.Row
		for _, row := range even {
			if row.TS.Equal(witness.TS) && strings.Contains(row.Line, witness.Line) {
				want = append(want, row)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("acknowledged frame literal query yielded %+v, want %+v", got, want)
		}
	}
	if objects != nil {
		// Bracket the final sample with a further ingest receipt as well.
		waitArchiveWrite(t, ctx, nextWrite)
		writes.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(fill(archiveBudgetRows))), http.StatusNoContent)
		checkArchiveNextReceipt(t, sampled, time.Now())
	}
	if marked.TS.IsZero() {
		t.Fatal("fixture has no marked system row")
	}
	params := url.Values{
		"start":    {marked.TS.Format(time.RFC3339Nano)},
		"end":      {marked.TS.Add(time.Millisecond).Format(time.RFC3339Nano)},
		"contains": {archiveBudgetMarker},
	}
	_, body := reads.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
	got, err := store.Decode(body)
	requireCheckpointOK(t, err)
	if !slices.Equal(got, []store.Row{marked}) {
		t.Fatalf("archived marker query yielded %+v, want %+v", got, marked)
	}
	checkPackedVmHWM(t, p, 96<<10)
	stopArchiveCheck(t, p)
}

func measureArchiveReadOverlap(t *testing.T, ctx context.Context, writes serviceClient, payload string,
	windows [2][]store.Row, read func(context.Context, int) time.Time, maxRawP95 time.Duration,
) time.Time {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	type writeResult struct {
		start, end time.Time
		err        error
	}
	startPost := make(chan struct{})
	done := make(chan writeResult, 1)
	go func() {
		<-startPost
		start := time.Now()
		response, err := recoveryRequest(ctx, writes, http.MethodPost, "/ingest", "", payload)
		if err == nil && response.status != http.StatusNoContent {
			err = fmt.Errorf("even POST returned %d %q", response.status, response.body)
		}
		done <- writeResult{start: start, end: time.Now(), err: err}
	}()
	var result writeResult
	defer func() {
		cancel()
		if result.end.IsZero() {
			<-done
		}
	}()
	const samplesPerWindow = 20
	var samples [2][]time.Duration
	type readInterval struct{ start, end time.Time }
	var inFlight []readInterval
	var firstRead time.Time
	for i := 0; ; i++ {
		window := i % 2
		reused := false
		requestCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
			reused = info.Reused
		}})
		start := time.Now()
		if i == 0 {
			firstRead = start
			close(startPost)
		}
		end := read(requestCtx, window)
		if !reused {
			t.Fatal("timed GET did not reuse the warmed connection")
		}
		samples[window] = append(samples[window], end.Sub(start))
		if window == 1 && len(samples[window]) >= samplesPerWindow && !result.end.IsZero() && result.end.Before(start) {
			break
		}
		if result.end.IsZero() {
			inFlight = append(inFlight, readInterval{start, end})
			select {
			case result = <-done:
				requireCheckpointOK(t, result.err)
			default:
			}
		}
	}
	overlap := 0
	for _, read := range inFlight {
		if read.start.Before(result.end) && result.start.Before(read.end) {
			overlap++
		}
	}
	t.Logf("POST took %s and overlapped %d GETs", result.end.Sub(result.start), overlap)
	if overlap == 0 {
		t.Fatalf("timed reads starting at %s did not overlap POST [%s, %s]", firstRead, result.start, result.end)
	}
	for i, timings := range samples {
		first := slices.Clone(timings[:samplesPerWindow])
		slices.Sort(first)
		firstP95 := first[(95*len(first)+99)/100-1]
		slices.Sort(timings)
		p95 := timings[(95*len(timings)+99)/100-1]
		stamp := windows[i][0].TS.Sub(packedJourneyStart).Milliseconds()
		t.Logf("fixture millisecond %d: %d full responses, p95 %s (first %d: %s)", stamp, len(timings), p95, samplesPerWindow, firstP95)
		if maxRawP95 > 0 && p95 > maxRawP95 {
			t.Errorf("fixture millisecond %d: p95 %s exceeds %s", stamp, p95, maxRawP95)
		}
	}
	return result.end
}

func waitArchiveWrite(t *testing.T, ctx context.Context, at time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func waitArchiveStartup(t *testing.T, ctx context.Context, client serviceClient, p *child, port int) {
	t.Helper()
	boot, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, boot, client, p, port)
	client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
}

func archiveCheckStatus(t *testing.T, ctx context.Context, client serviceClient) checkpointStatus {
	t.Helper()
	h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
	return decodeCheckpointStatus(t, h, body)
}

func waitArchiveCoverage(t *testing.T, ctx context.Context, client serviceClient, rows uint64) checkpointStatus {
	t.Helper()
	var status checkpointStatus
	waitPackedCondition(t, ctx, func() bool {
		status = archiveCheckStatus(t, ctx, client)
		return status.Rows == rows && status.ArchivedRows == rows && status.ArchiveCount > 0 && status.OldestArchiveID != ""
	})
	return status
}

func stopArchiveCheck(t *testing.T, p *child) {
	t.Helper()
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
	}
}

func archiveAllocatedBytes(ctx context.Context, dir string) (int64, error) {
	output, err := exec.CommandContext(ctx, "du", "-s", "-B1", "--", dir).CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("du: %w: %s", err, output)
	}
	count, path, ok := strings.Cut(string(output), "\t")
	if !ok || path != dir+"\n" {
		return 0, fmt.Errorf("unexpected du output %q", output)
	}
	return strconv.ParseInt(count, 10, 64)
}

func checkArchiveNextReceipt(t *testing.T, sample, ack time.Time) {
	t.Helper()
	if !sample.IsZero() {
		lag := ack.Sub(sample)
		t.Logf("next ingest acknowledged %s after the allocation sample", lag)
		if lag < 0 || lag > 750*time.Millisecond {
			t.Errorf("next ingest acknowledged %s after the sample, want 0–750 ms", lag)
		}
	}
}

func checkArchiveAllocation(t *testing.T, ctx context.Context, dir string, prefix archiveBudgetPrefix, objects *archiveObjectServer, ack time.Time) time.Time {
	t.Helper()
	limit := prefix.zstdBytes * 9 / 10
	var allocated, peak, total int64
	var sample time.Time
	var classes map[string]int64
	var err error
	// Maintenance can still move or remove files during the measurement.
	// Take du first and keep its reading even if the breakdown needs a retry.
	for range 4 {
		allocated, err = archiveAllocatedBytes(ctx, dir)
		requireCheckpointOK(t, err)
		var objectBytes int64
		if objects != nil {
			objects.mu.Lock()
			for _, object := range objects.objects {
				objectBytes += int64(len(object))
			}
			objects.mu.Unlock()
		}
		if sample.IsZero() {
			sample = time.Now()
			if lag := sample.Sub(ack); objects != nil && (lag < 0 || lag > 100*time.Millisecond) {
				t.Errorf("allocation sampled %s after receipt, want 0–100 ms", lag)
			}
		}
		peak = max(peak, allocated+objectBytes)
		total, classes, err = archiveAllocationBreakdown(dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		requireCheckpointOK(t, err)
		if allocated == total {
			t.Logf("%d rows: sampled after %s, local %d bytes, objects %d, peak %d, Zstd %d, ceiling %d, allocation by file class %v",
				prefix.rows, sample.Sub(ack), allocated, objectBytes, peak, prefix.zstdBytes, limit, classes)
			if peak > limit {
				t.Errorf("%d rows: allocated %d bytes, ceiling %d", prefix.rows, peak, limit)
			}
			return sample
		}
	}
	t.Fatalf("%d rows: could not reconcile du (peak %d) with %d bytes by class %v: %v", prefix.rows, peak, total, classes, err)
	return time.Time{}
}

func archiveAllocationBreakdown(dir string) (int64, map[string]int64, error) {
	const stageDir = ".bog-checkpoint-stage"
	stagePath := filepath.Join(dir, stageDir) + string(filepath.Separator)
	type inode struct{ device, number uint64 }
	seen := make(map[inode]struct{})
	classes := map[string]int64{
		"segments": 0, "projections": 0, "postings": 0, "raw indexes": 0,
		"WAL": 0, "manifests": 0, "staging": 0, "directories": 0, "other": 0,
	}
	var total int64
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		stat := info.Sys().(*syscall.Stat_t)
		if !entry.IsDir() && stat.Nlink > 1 {
			id := inode{uint64(stat.Dev), stat.Ino}
			if _, ok := seen[id]; ok {
				return nil // du counts a staging link and its installed name once.
			}
			seen[id] = struct{}{}
		}
		name := entry.Name()
		class := "other"
		switch {
		case entry.IsDir():
			class = "directories"
		case strings.HasPrefix(path, stagePath), strings.HasSuffix(name, ".tmp"),
			strings.HasPrefix(name, ".bog-commit-"), strings.HasPrefix(name, ".bog-wal-init-"),
			strings.HasPrefix(name, ".bog-history-pin-stage-"):
			class = "staging"
		case strings.HasSuffix(name, ".raw-index"), strings.Contains(name, ".remote-search-"):
			class = "raw indexes"
		case strings.HasSuffix(name, ".projected"):
			class = "projections"
		case strings.HasSuffix(name, ".events"), strings.HasSuffix(name, ".event-directory"):
			class = "postings"
		case name == "bog.checkpoint", strings.HasPrefix(name, "bog-checkpoint-"):
			class = "manifests"
		case strings.HasPrefix(name, "bog-segment-"):
			class = "segments"
		case strings.HasPrefix(name, "bog.wal"), strings.HasPrefix(name, "bog.authority"), name == "bog.commit":
			class = "WAL"
		}
		bytes := stat.Blocks * 512
		classes[class] += bytes
		total += bytes
		return nil
	})
	return total, classes, err
}

func TestArchiveAllocationBreakdown(t *testing.T) {
	dir := t.TempDir()
	requireCheckpointOK(t, os.Mkdir(filepath.Join(dir, ".bog-checkpoint-stage"), 0700))
	want := make(map[string]int64)
	for _, tc := range []struct{ name, class string }{
		{".bog-checkpoint-stage/bog-segment-staged", "staging"},
		{"bog-segment-current", "segments"},
		{"bog-segment-pinned", "segments"},
		{"bog-segment-current.projected", "projections"},
		{"bog-segment-current.events", "postings"},
		{"bog-segment-current.event-directory", "postings"},
		{"bog-segment-current.raw-index", "raw indexes"},
		{"bog-segment-current.remote-search-digest", "raw indexes"},
		{"bog-segment-current.raw-index.tmp", "staging"},
		{"bog.wal.tail-current", "WAL"},
		{"bog-checkpoint-current", "manifests"},
		{".bog-history-pin-current", "other"},
	} {
		path := filepath.Join(dir, tc.name)
		requireCheckpointOK(t, os.WriteFile(path, []byte(tc.name), 0600))
		info, err := os.Stat(path)
		requireCheckpointOK(t, err)
		want[tc.class] += info.Sys().(*syscall.Stat_t).Blocks * 512
	}
	requireCheckpointOK(t, os.Link(filepath.Join(dir, ".bog-checkpoint-stage/bog-segment-staged"), filepath.Join(dir, "bog-segment-staged")))
	total, classes, err := archiveAllocationBreakdown(dir)
	requireCheckpointOK(t, err)
	for class, bytes := range want {
		if classes[class] != bytes {
			t.Errorf("%s allocated %d bytes, want %d", class, classes[class], bytes)
		}
	}
	allocated, err := archiveAllocatedBytes(t.Context(), dir)
	requireCheckpointOK(t, err)
	if allocated != total {
		t.Fatalf("du reported %d bytes, breakdown totals %d (%v)", allocated, total, classes)
	}
}
