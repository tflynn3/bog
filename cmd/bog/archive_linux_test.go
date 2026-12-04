package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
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
	"bog/internal/ingest"
	"bog/internal/store"
)

// Time one live selection with a growing catalog and two admitted scans.
// Fixture seeding, append, scan setup and retirement run outside the timer.
func BenchmarkArchivePublicationWithReaders(b *testing.B) {
	b.StopTimer()
	ctx := b.Context()
	dir := b.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		b.Fatal(err)
	}
	s, err := openRetained(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := s.close(context.Background()); err != nil {
			b.Error(err)
		}
	}()
	appendRow := func(i int) {
		rows := []store.Row{archiveFixtureRow(i, false, false)}
		if err := s.Append(encodePackedJourneyBatch(rows), rows); err != nil {
			b.Fatal(err)
		}
	}
	advance := func(i int) {
		if err := s.compact(ctx, compactionJob{cutoff: uint64(i + 1)}); err != nil {
			b.Fatal(err)
		}
	}
	reclaim := func() {
		if err := s.reclaim(ctx); err != nil {
			b.Fatal(err)
		}
	}
	const inherited = 512
	for i := range inherited {
		appendRow(i)
		advance(i)
		reclaim()
	}
	b.ReportAllocs()
	for i := range b.N {
		appendRow(inherited + i)
		func() {
			raw, err := s.pin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := raw.close(); err != nil {
					b.Error(err)
				}
			}()
			typed, err := s.pin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := typed.close(); err != nil {
					b.Error(err)
				}
			}()
			start, end := packedJourneyStart, packedJourneyStart.Add(time.Hour)
			ready := make(chan struct{}, 2)
			release := make(chan struct{})
			completed := make(chan error, 2)
			hold := func() error {
				ready <- struct{}{}
				<-release
				return io.EOF
			}
			go func() {
				completed <- raw.reader.Scan(ctx, history.Query{Start: start, End: end}, func(checkpoint.BlockRow) error {
					return hold()
				})
			}()
			go func() {
				completed <- typed.reader.ScanProjectedEvents(ctx, start, end, ingest.OCSFFilter{ClassUID: 3002}, nil, func(history.ProjectedEvent) error {
					return hold()
				})
			}()
			count := 0
			defer func() {
				close(release)
				for ; count < 2; count++ {
					if err := <-completed; !errors.Is(err, io.EOF) {
						b.Errorf("held scan returned %v", err)
					}
				}
			}()
			for range 2 {
				select {
				case <-ready:
				case err := <-completed:
					count++
					b.Fatalf("scan did not reach its visitor: %v", err)
				}
			}
			b.StartTimer()
			advance(inherited + i)
			b.StopTimer()
		}()
		reclaim()
	}
}

func TestStandaloneArchiveRollover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	binary := buildPackedBog(t, ctx, "../..")
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	for _, rawOnly := range []bool{true, false} {
		t.Run(map[bool]string{true: "raw only", false: "typed events"}[rawOnly], func(t *testing.T) {
			first, second := 12_000, 24_000
			if os.Getenv("BOG_ARCHIVE_RELEASE_SCALE") == "1" {
				first, second = 120_000, 240_000
				if !rawOnly {
					first, second = 160_000, 164_000
				}
			}
			testArchiveRollover(t, ctx, binary, rawOnly, first, second)
		})
	}
}

func TestLargeArchiveAdvanceUsesBlockSearchIndexWhenRawPagesCannotFit(t *testing.T) {
	dir := privateDataDir(t)
	owner, handler := eventServer(t, dir, 1<<30)
	ctx := t.Context()
	appendRows := func(rows []store.Row) {
		t.Helper()
		requireCheckpointOK(t, owner.Append(encodePackedJourneyBatch(rows), rows))
	}
	advance := func(cutoff uint64) {
		t.Helper()
		requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: cutoff}))
		requireCheckpointOK(t, owner.reclaim(ctx))
	}

	// Divide the warm search budget across existing small archives. Their
	// rows are too small to build block indexes of their own.
	const inherited = 80
	for i := range inherited {
		appendRows([]store.Row{archiveFixtureRow(i, false, false)})
		advance(uint64(i + 1))
	}
	rows := make([]store.Row, 10_000)
	for i := range rows {
		rows[i] = archiveFixtureRow(inherited+i, false, i == 100)
	}
	want := rows[100]
	for batch := range slices.Chunk(rows, 1_000) {
		appendRows(batch)
	}

	bounds := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339Nano)},
		"end":   {packedJourneyStart.Add(time.Minute).Format(time.RFC3339Nano)},
		"limit": {"2"},
	}
	checkSearch := func() {
		t.Helper()
		bounds.Set("contains", "rollprobe from 192.0.2.8")
		raw := eventRequest(t, handler, http.MethodGet, "/query?"+bounds.Encode())
		if raw.Code != http.StatusOK || raw.Header().Get("Bog-Next-Cursor") != "" {
			t.Fatalf("raw response = %d %q", raw.Code, raw.Body)
		}
		requireRawEventRows(t, raw.Body, []store.Row{want})
		bounds.Del("contains")
		bounds.Set("class_uid", "3002")
		bounds.Set("user.name", "rollprobe")
		requireEvents(t, eventRequest(t, handler, http.MethodGet, "/events?"+bounds.Encode()), want)
		bounds.Del("class_uid")
		bounds.Del("user.name")
	}
	checkSearch()
	advance(uint64(inherited + len(rows)))
	wire, _, err := owner.readManifest(owner.manifest)
	requireCheckpointOK(t, err)
	manifest, _, err := checkpoint.DecodeManifest(wire)
	requireCheckpointOK(t, err)
	if len(manifest.Segments) != inherited+1 {
		t.Fatalf("created %d segments, want one new archive", len(manifest.Segments))
	}
	name := manifest.Segments[inherited].Name
	wire, err = os.ReadFile(filepath.Join(dir, name))
	requireCheckpointOK(t, err)
	block, err := checkpoint.OpenBlock(wire)
	requireCheckpointOK(t, err)
	if !block.ArchivePacked() {
		t.Fatal("fixture did not create a shared-template archive")
	}
	_, err = os.Stat(filepath.Join(dir, name+".raw-index"))
	requireCheckpointOK(t, err)
	checkSearch()
}

func testArchiveRollover(t *testing.T, ctx context.Context, binary string, rawOnly bool, first, second int) {
	t.Helper()
	dir := privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 4 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	var flags []string
	if rawOnly {
		flags = []string{"-ocsf=false"}
	}
	boot := func() *child {
		startup, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "", flags...)
		waitForCrashTestHealth(t, startup, client, p, addr.Port)
		client.expectResponseContext(t, startup, http.MethodGet, "/ready", "", http.StatusOK)
		return p
	}
	status := func() checkpointStatus {
		h, b := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, h, b)
	}
	waitArchive := func(want int, search func()) checkpointStatus {
		var current checkpointStatus
		var lastSearch time.Time
		waitPackedCondition(t, ctx, func() bool {
			if search != nil && time.Since(lastSearch) >= 200*time.Millisecond {
				search()
				lastSearch = time.Now()
			}
			current = status()
			return current.ArchivedRows == uint64(want)
		})
		if current.Rows != uint64(want) || current.ArchiveCount == 0 || current.OldestArchiveID == "" {
			t.Fatalf("invalid archive status: %+v", current)
		}
		return current
	}

	bounds := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339)},
		"end":   {packedJourneyStart.Add(24 * time.Hour).Format(time.RFC3339)},
	}
	query := func(path string, args url.Values, code int) (http.Header, []byte) {
		values := make(url.Values, len(bounds)+len(args))
		for k, v := range bounds {
			values[k] = v
		}
		for k, v := range args {
			values[k] = v
		}
		return client.expectResponseContext(t, ctx, http.MethodGet, path+"?"+values.Encode(), "", code)
	}
	rawMatches := func(probe string, want []store.Row) {
		_, b := query("/query", url.Values{"contains": {probe}, "limit": {"5"}}, http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(b), want)
	}

	rows := make([]store.Row, second+2)
	for i := range rows {
		rows[i] = archiveFixtureRow(i, rawOnly, i < 2 || i >= second)
	}
	sealed := rows[second-2 : second]
	for i := range sealed {
		sealed[i] = archiveFixtureRow(second-2+i, rawOnly, true)
		sealed[i].Line = strings.Replace(sealed[i].Line, "rollprobe", "sealprobe", 1)
	}
	typedMatches := func(includeNew, checkMisses bool) {
		if rawOnly {
			return
		}
		for fixture := range 2 {
			params, field := archiveEventProbe(fixture)
			want := []store.Row{rows[fixture]}
			if includeNew {
				want = append(want, rows[second+fixture])
			}
			_, result := query("/events", params, http.StatusOK)
			requireEventRows(t, bytes.NewReader(result), want...)
			if checkMisses {
				params.Set(field, params.Get(field)+"x")
				_, result = query("/events", params, http.StatusOK)
				requireEventRows(t, bytes.NewReader(result))
			}
		}
	}
	p := boot()
	archiveIngestWave(t, ctx, addr.String(), rows[:first], nil)
	oldest := waitArchive(first, nil)
	rawMatches("rollprobe", rows[:2])
	typedMatches(false, false)
	t.Log("after first archive wave")
	checkPackedVmHWM(t, p, 65_536)
	searchDuringRollover := func() {
		rawMatches("rollprobe", rows[:2])
		typedMatches(false, false)
	}
	started := time.Now()
	archiveIngestWave(t, ctx, addr.String(), rows[first:second], searchDuringRollover)
	rolled := waitArchive(second, searchDuringRollover)
	t.Logf("second ingest wave through archive selection took %s", time.Since(started))
	if rolled.ArchiveCount <= oldest.ArchiveCount || rolled.OldestArchiveID != oldest.OldestArchiveID {
		t.Fatalf("archive rollover changed oldest or did not add an archive: before %+v, after %+v", oldest, rolled)
	}
	client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(rows[second:])), http.StatusNoContent)
	want := slices.Concat(rows[:2], rows[second:])
	check := func() {
		rawMatches("rollprobe", want)
		rawMatches("sealprobe", sealed)
		if rawOnly {
			h, b := query("/events", url.Values{"class_uid": {"3002"}}, http.StatusForbidden)
			if h.Get("Content-Type") != "text/plain; charset=utf-8" || string(b) != "OCSF disabled\n" {
				t.Fatalf("disabled events: %v %q", h, b)
			}
			client.expectResponseContext(t, ctx, http.MethodGet, "/events", "", http.StatusBadRequest)
			h, b = client.expectResponseContext(t, ctx, http.MethodPost, "/events", "", http.StatusMethodNotAllowed)
			if h.Get("Allow") != "GET" || len(b) != 0 {
				t.Fatalf("event method rejection: %v %q", h, b)
			}
			return
		}
		typedMatches(true, true)
		for fixture, row := range sealed {
			params, field := archiveEventProbe(fixture)
			params.Set(field, strings.Replace(params.Get(field), "rollprobe", "sealprobe", 1))
			_, result := query("/events", params, http.StatusOK)
			requireEventRows(t, bytes.NewReader(result), row)
		}
	}
	check()
	if current := status(); current.ArchivedRows != uint64(second) {
		t.Fatalf("tail was expected to be searchable without sealing: %+v", current)
	}
	t.Log("after rollover and tail search")
	checkPackedVmHWM(t, p, 65_536)
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))

	p = boot()
	current := status()
	if current.OldestArchiveID != rolled.OldestArchiveID || current.ArchiveCount < rolled.ArchiveCount {
		t.Fatalf("archive changed on restart: before %+v, after %+v", rolled, current)
	}
	check()
	params := url.Values{"page": {"1"}, "limit": {"1000"}}
	next := 0
	for {
		h, b := query("/query", params, http.StatusOK)
		page, err := store.Decode(b)
		requireCheckpointOK(t, err)
		if len(page) == 0 || len(page) > len(rows)-next || !slices.Equal(page, rows[next:next+len(page)]) {
			t.Fatalf("raw pagination diverged at row %d (page contains %d)", next, len(page))
		}
		next += len(page)
		cursor := h.Get("Bog-Next-Cursor")
		if cursor == "" {
			break
		}
		params.Del("page")
		params.Set("cursor", cursor)
	}
	if next != len(rows) {
		t.Fatalf("raw pagination returned %d of %d rows", next, len(rows))
	}
	t.Log("after restart and cursor walk")
	checkPackedVmHWM(t, p, 65_536)
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
	if rawOnly {
		files, err := os.ReadDir(dir)
		requireCheckpointOK(t, err)
		for _, entry := range files {
			name := entry.Name()
			if strings.HasSuffix(name, ".events") || strings.HasSuffix(name, ".projected") {
				t.Fatalf("raw-only storage created event sidecar %q", filepath.Join(dir, name))
			}
		}
	}
}

func archiveEventProbe(fixture int) (url.Values, string) {
	params := url.Values{"status_id": {"1"}, "limit": {"3"}}
	if fixture == 0 {
		params.Set("class_uid", "3002")
		params.Set("user.name", "rollprobe")
		return params, "user.name"
	}
	params.Set("class_uid", "1007")
	params.Set("process.cmd_line", "stat /var/lib/rollprobe")
	return params, "process.cmd_line"
}

func archiveFixtureRow(i int, rawOnly, match bool) store.Row {
	sum := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
	ip := fmt.Sprintf("10.%d.%d.%d", sum[0], sum[1], sum[2])
	value := fmt.Sprintf("u%x", sum[:8])
	if match {
		ip, value = "192.0.2.8", "rollprobe"
	}
	var line string
	switch {
	case rawOnly && !match && i%2 == 0:
		line = fmt.Sprintf("level=warn service=api request_id=%s tenant=%d path=/v%d/orders/%d ms=%d", value, sum[0], sum[2]%32, sum[1], sum[2])
	case rawOnly && !match:
		line = fmt.Sprintf("Jan 2 00:00:00 host%d kernel: device %s rejected block %d at sector %d", sum[2]%32, value, sum[0], sum[1])
	case rawOnly || i%2 == 0:
		line = fmt.Sprintf("Jan 2 00:00:00 host sshd[%d]: Accepted publickey for %s from %s port 2222 ssh2", sum[0], value, ip)
	default:
		line = fmt.Sprintf("type=USER_CMD msg=audit(1767312000.001:%d): uid=0 auid=%d msg='cmd=\"stat /var/lib/%s\" addr=%s res=success'", i, sum[0], value, ip)
	}
	return store.Row{TS: packedJourneyStart.Add(time.Duration(i) * time.Millisecond), Line: line}
}

func archiveIngestWave(t *testing.T, ctx context.Context, addr string, rows []store.Row, during func()) {
	t.Helper()
	const writers, batchSize = 8, 500
	var failures [writers]error
	var group sync.WaitGroup
	for worker := range writers {
		group.Go(func() {
			client := &http.Client{Transport: &http.Transport{}, Timeout: 4 * time.Second}
			defer client.CloseIdleConnections()
			for first := worker * batchSize; first < len(rows); first += writers * batchSize {
				batch := rows[first:min(first+batchSize, len(rows))]
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/ingest", bytes.NewReader(encodePackedJourneyBatch(batch)))
				if err != nil {
					failures[worker] = err
					return
				}
				response, err := client.Do(req)
				if err != nil {
					failures[worker] = err
					return
				}
				body, readErr := io.ReadAll(io.LimitReader(response.Body, 4096))
				if err := errors.Join(readErr, response.Body.Close()); err != nil {
					failures[worker] = err
					return
				}
				if response.StatusCode != http.StatusNoContent {
					failures[worker] = fmt.Errorf("ingest batch at %s returned %s %q", batch[0].TS, response.Status, body)
					return
				}
			}
		})
	}
	defer group.Wait()
	if during != nil {
		during()
	}
	group.Wait()
	requireCheckpointOK(t, errors.Join(failures[:]...))
}
