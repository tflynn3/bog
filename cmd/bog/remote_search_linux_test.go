package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/trace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

type searchRangeHold struct {
	started chan struct{}
	release chan struct{}
}

type searchObjectServer struct {
	*archiveObjectServer
	hold atomic.Pointer[searchRangeHold]

	trafficMu sync.Mutex
	traffic   searchTraffic
	parquet   http.Handler
}

type searchTraffic struct {
	body, ranged, largest int64
	ranges, requests      int
}

func (s searchTraffic) metadataBytes() int64 { return s.body - s.ranged }

func (s *searchObjectServer) takeTraffic() searchTraffic {
	s.trafficMu.Lock()
	defer s.trafficMu.Unlock()
	got := s.traffic
	s.traffic = searchTraffic{}
	return got
}

type searchObjectResponse struct {
	http.ResponseWriter
	server  *searchObjectServer
	request *http.Request
	archive bool
	status  int
}

func (w *searchObjectResponse) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *searchObjectResponse) Write(p []byte) (int, error) {
	s := w.server
	s.trafficMu.Lock()
	defer s.trafficMu.Unlock()
	n, err := w.ResponseWriter.Write(p)
	s.traffic.body += int64(n)
	if w.archive && w.status == http.StatusPartialContent {
		var first, last, size int64
		count, parseErr := fmt.Sscanf(w.Header().Get("Content-Range"), "bytes %d-%d/%d", &first, &last, &size)
		requestRange := w.request.Header.Get("Range")
		if count != 3 || parseErr != nil || w.request.Method != http.MethodGet || first < 0 || last < first || last >= size ||
			requestRange != fmt.Sprintf("bytes=%d-%d", first, last) || int64(n) != last-first+1 || n > 256<<10 {
			s.t.Errorf("invalid S3 206 response %q for %q (%d body bytes)", w.Header().Get("Content-Range"), requestRange, n)
		} else {
			s.traffic.ranges++
			s.traffic.ranged += int64(n)
			s.traffic.largest = max(s.traffic.largest, int64(n))
		}
	}
	return n, err
}

func (s *searchObjectServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	archive := !strings.HasPrefix(r.URL.Path, "/logs/parquet/")
	s.trafficMu.Lock()
	s.traffic.requests++
	s.trafficMu.Unlock()
	if archive && r.Method == http.MethodGet && r.Header.Get("Range") != "" {
		if hold := s.hold.Swap(nil); hold != nil {
			close(hold.started)
			select {
			case <-hold.release:
			case <-r.Context().Done():
				return
			}
		}
	}
	response := &searchObjectResponse{ResponseWriter: w, server: s, request: r, archive: archive}
	if !archive {
		if s.parquet == nil {
			http.NotFound(response, r)
		} else {
			s.parquet.ServeHTTP(response, r)
		}
		return
	}
	s.archiveObjectServer.ServeHTTP(response, r)
}

func TestRemoteSearchHTTP(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	objects := &searchObjectServer{archiveObjectServer: &archiveObjectServer{t: t, objects: make(map[string][]byte)}}
	server := httptest.NewServer(objects)
	defer server.Close()
	dir := privateDataDir(t)
	cfg := config{
		dir: dir, archiveURL: server.URL + "/logs/test", maxResponseBytes: httpapi.DefaultQueryMaxResponseBytes,
		queryConcurrency: httpapi.DefaultQueryConcurrency, queryWorkBudget: defaultRetainedQueryWork,
	}
	ctx, stop := context.WithTimeout(t.Context(), 25*time.Second)
	defer stop()
	open := func() (*retained, http.Handler, func()) {
		t.Helper()
		s, err := openServingStorage(ctx, cfg, nil)
		requireCheckpointOK(t, err)
		probe, err := s.active.root.Open(".")
		requireCheckpointOK(t, err)
		h, api := newStorageHandler(ctx, cfg, s, probe, false)
		closeServer := sync.OnceFunc(func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if err := errors.Join(api.Close(closeCtx), probe.Close(), s.active.close(closeCtx)); err != nil {
				t.Error(err)
			}
		})
		return s.active, h, closeServer
	}
	s, handler, shut := open()
	defer shut()
	start, end := eventEpoch, eventEpoch.Add(24*time.Hour)
	bounds := func(lo, hi time.Time) string {
		return url.Values{"start": {lo.Format(time.RFC3339Nano)}, "end": {hi.Format(time.RFC3339Nano)}}.Encode()
	}
	raw := func(literal string) string {
		return "/query?page=1&contains=" + url.QueryEscape(literal) + "&" + bounds(start, end)
	}
	events := func(filter string) string { return "/events?" + filter + "&" + bounds(start, end) }

	const count = 32_768
	const witness = count / 2
	rows := make([]store.Row, count)
	var hashes [4]string
	var classOnly []store.Row
	for i := range rows {
		line := fmt.Sprintf("edge worker completed replica transfer to datanode %d lane 17", i%32)
		if variant := i % 32; variant < 4 {
			hash := fmt.Sprintf("%x", sha256.Sum256([]byte(strconv.Itoa(i))))
			if i >= witness && i < witness+4 {
				hashes[variant] = hash
			}
			switch variant {
			case 0, 1:
				status := [...]string{"Accepted", "Failed"}[variant]
				line = fmt.Sprintf("Jan 2 00:00:00 edge sshd[%d]: %s password for u%s from 192.0.2.8 port 2222 ssh2", i, status, hash)
			case 2:
				actor := 1000
				if i == witness+32+2 {
					actor = 1001
				}
				line = fmt.Sprintf("type=USER_CMD cmd=\"stat /srv/%s\" auid=%d addr=192.0.2.8 res=success", hash, actor)
			case 3:
				line = fmt.Sprintf("type=ADD_USER acct=u%s id=%d auid=0 addr=192.0.2.8 res=success", hash, i+1000)
			}
		}
		rows[i] = store.Row{TS: start.Add(time.Duration(i/2) * time.Millisecond), Line: line}
		if i%32 < 2 && len(classOnly) < 128 {
			classOnly = append(classOnly, rows[i])
		}
	}
	write := func(batch ...store.Row) {
		t.Helper()
		if got := eventRequest(t, handler, http.MethodPost, "/ingest", batch...); got.Code != http.StatusNoContent || got.Body.Len() != 0 {
			t.Fatalf("ingest = %d %s", got.Code, got.Body)
		}
	}
	// Put long matches in separate runs so delivery must read their raw
	// locators again after candidate selection has switched sources.
	var revisited []store.Row
	for i := range 2 {
		row := store.Row{TS: start.Add(-time.Minute).Add(time.Duration(i) * time.Second),
			Line: fmt.Sprintf("type=USER_CMD cmd=\"id\" auid=1000 addr=192.0.2.8 res=success serial=%d pad=%s", i, strings.Repeat("x", 512))}
		write(row)
		revisited = append(revisited, row)
		requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(i + 1)}))
	}
	for batch := range slices.Chunk(rows, 256) {
		write(batch...)
	}
	totalRows := uint64(count + len(revisited))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: totalRows}))
	filters := []string{
		"class_uid=3002&status_id=1&user.name=u" + hashes[0],
		"class_uid=3002&status_id=2&user.name=u" + hashes[1],
		"class_uid=1007&actor.user.uid=1000&process.cmd_line=" + url.QueryEscape("stat /srv/"+hashes[2]),
		fmt.Sprintf("class_uid=3001&activity_id=1&user.uid=%d&user.name=u%s", witness+3+1000, hashes[3]),
	}
	exactIP := func(filter, ip string) string {
		return events(filter + "&src_endpoint.ip=" + url.QueryEscape(ip))
	}
	for i, filter := range filters {
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filter)), rows[witness+i])
		requireEvents(t, eventRequest(t, handler, http.MethodGet, exactIP(filter, "192.0.2.8")), rows[witness+i])
		requireEvents(t, eventRequest(t, handler, http.MethodGet, exactIP(filter, "192.0.2.9")))
	}
	splitPredicates := []struct {
		name, filter string
	}{
		{"authentication user and status", "class_uid=3002&status_id=2&user.name=u" + hashes[0]},
		{"command and actor", "class_uid=1007&actor.user.uid=1001&process.cmd_line=" + url.QueryEscape("stat /srv/"+hashes[2])},
		{"account name and UID", fmt.Sprintf("class_uid=3001&activity_id=1&user.name=u%s&user.uid=%d",
			hashes[3], witness+3+32+1000)},
	}
	for _, tc := range splitPredicates {
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(tc.filter)))
	}
	got := eventRequest(t, handler, http.MethodPost, "/archive/offload?before="+url.QueryEscape(end.Format(time.RFC3339Nano)))
	var receipt history.ArchiveReceipt
	if got.Code != http.StatusOK || json.Unmarshal(got.Body.Bytes(), &receipt) != nil ||
		receipt != (history.ArchiveReceipt{NewRows: totalRows, ArchivedRows: totalRows}) {
		t.Fatalf("offload = %d %s", got.Code, got.Body)
	}
	shut()
	objects.mu.Lock()
	objects.readStatus = http.StatusNotFound
	var storedBytes int64
	for _, object := range objects.objects {
		storedBytes += int64(len(object))
	}
	objects.mu.Unlock()
	objects.takeTraffic()
	s, handler, shut = open()
	defer shut()
	if startup := objects.takeTraffic().body; startup != 0 {
		t.Fatalf("restart requested %d S3 bytes", startup)
	}
	objects.mu.Lock()
	objects.readStatus = 0
	objects.mu.Unlock()

	revisitQuery := "/events?class_uid=1007&process.cmd_line=id&" + bounds(revisited[0].TS, start)
	requireEvents(t, eventRequest(t, handler, http.MethodGet, revisitQuery), revisited...)
	if traffic := objects.takeTraffic(); traffic.ranges != len(revisited) || traffic.metadataBytes() != 0 {
		t.Fatalf("revisiting archived run locators fetched extra ranges: %+v", traffic)
	}

	infix := hashes[0][8:24]
	query := func(path string, want ...store.Row) {
		t.Helper()
		w := eventRequest(t, handler, http.MethodGet, path)
		if w.Code != http.StatusOK {
			t.Fatalf("%s = %d %s", path, w.Code, w.Body)
		}
		requireRawEventRows(t, w.Body, want)
	}
	query(raw(infix), rows[witness])
	rawBytes := objects.takeTraffic().body
	if rawBytes == 0 || rawBytes >= storedBytes/2 {
		t.Fatalf("selective raw requested %d B of %d B", rawBytes, storedBytes)
	}
	query(raw("!bog84miss!" + infix))
	if received := objects.takeTraffic().body; received != 0 {
		t.Fatalf("raw miss requested %d B", received)
	}
	query("/query?"+bounds(rows[witness].TS.Add(-3*time.Millisecond), rows[witness].TS.Add(3*time.Millisecond)), rows[witness-6:witness+6]...)
	for i, filter := range filters {
		objects.takeTraffic()
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filter)), rows[witness+i])
		if received := objects.takeTraffic().body; received == 0 || received >= storedBytes/2 {
			t.Fatalf("exact event filter %q requested %d B of %d B", filter, received, storedBytes)
		}
		requireEvents(t, eventRequest(t, handler, http.MethodGet, exactIP(filter, "192.0.2.8")), rows[witness+i])
		requireEvents(t, eventRequest(t, handler, http.MethodGet, exactIP(filter, "192.0.2.9")))
	}
	for _, tc := range splitPredicates {
		t.Run(tc.name, func(t *testing.T) {
			objects.takeTraffic()
			requireEvents(t, eventRequest(t, handler, http.MethodGet, events(tc.filter)))
			if traffic := objects.takeTraffic(); traffic.body != 0 {
				t.Fatalf("predicates on different originals fetched archived data: %+v", traffic)
			}
		})
	}
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events("class_uid=3002&user.name=absent-bog84-user")))
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events("class_uid=3001&user.name=u"+hashes[3]+"&user.uid=42")))
	if traffic := objects.takeTraffic(); traffic.body >= storedBytes/2 {
		t.Fatalf("typed archive misses transferred %d B of %d B", traffic.body, storedBytes)
	}
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events("class_uid=3002&limit=128")), classOnly...)

	for i, path := range []string{raw(infix), events(filters[0])} {
		func() {
			hold := &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
			objects.hold.Store(hold)
			release := sync.OnceFunc(func() { close(hold.release) })
			defer release()
			reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(reqCtx, http.MethodGet, path, nil))
				done <- w
			}()
			select {
			case <-hold.started:
			case <-reqCtx.Done():
				t.Fatalf("%s did not start a remote range", path)
			}
			row := store.Row{TS: end.Add(time.Duration(i) * time.Second), Line: "hot during archived range read"}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/ingest",
				bytes.NewReader(encodePackedJourneyBatch([]store.Row{row}))))
			if w.Code != http.StatusNoContent || w.Body.Len() != 0 || reqCtx.Err() != nil {
				t.Fatalf("ingest with held archive range = %d %s (%v)", w.Code, w.Body, reqCtx.Err())
			}
			release()
			select {
			case w := <-done:
				if i == 0 {
					if w.Code != http.StatusOK {
						t.Fatalf("released raw query = %d %s", w.Code, w.Body)
					}
					requireRawEventRows(t, w.Body, rows[witness:witness+1])
				} else {
					requireEvents(t, w, rows[witness])
				}
			case <-reqCtx.Done():
				t.Fatalf("released query failed to finish: %v", reqCtx.Err())
			}
		}()
	}

	earlier := store.Row{TS: start, Line: rows[witness].Line}
	write(earlier, rows[witness])
	query(raw(infix), earlier, rows[witness], rows[witness])
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filters[0])), earlier, rows[witness], rows[witness])
	requireEvents(t, eventRequest(t, handler, http.MethodGet, exactIP(filters[0], "192.0.2.8")), earlier, rows[witness], rows[witness])
	for _, status := range []int{http.StatusNotFound, 0} {
		objects.mu.Lock()
		objects.readStatus, objects.corrupt = status, status == 0
		objects.mu.Unlock()
		for _, path := range []string{raw(infix), events(filters[0])} {
			w := eventRequest(t, handler, http.MethodGet, path)
			if w.Code != http.StatusServiceUnavailable || w.Body.String() != "archive unavailable\n" || w.Header().Get("Bog-Next-Cursor") != "" {
				t.Fatalf("required range failure for %s = %d %q %v", path, w.Code, w.Body, w.Header())
			}
		}
	}
	objects.mu.Lock()
	objects.corrupt = false
	objects.mu.Unlock()

	work := store.NewQueryWork(ctx, defaultRetainedQueryWork)
	req := httpapi.EventRequest{Start: start, End: end, Filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{
		ClassUID: ingest.Authentication, User: "u" + hashes[0], Status: ingest.Success,
	}}}
	source := archiveSearchSource{s}
	req.ScanBytes = source.EventScanBytes(req)
	capture, err := source.OpenEvents(ctx, req, work)
	requireCheckpointOK(t, err)
	var projected []time.Time
	err = capture.(httpapi.ProjectedEventCapture).ScanProjected(ctx, req, work, func(ts time.Time, e ingest.OCSFEvent) error {
		if !req.Filter.Matches(e) {
			return fmt.Errorf("projected unexpected event %+v", e)
		}
		projected = append(projected, ts)
		return nil
	})
	requireCheckpointOK(t, errors.Join(err, capture.Close()))
	slices.SortFunc(projected, time.Time.Compare)
	if !slices.Equal(projected, []time.Time{earlier.TS, rows[witness].TS, rows[witness].TS}) {
		t.Fatalf("projected witnesses = %v", projected)
	}

	files, err := filepath.Glob(filepath.Join(dir, "*.remote-search-*"))
	requireCheckpointOK(t, err)
	if len(files) == 0 {
		t.Fatal("no durable remote search indexes")
	}
	for _, name := range files {
		requireCheckpointOK(t, os.Truncate(name, 0))
	}
	if w := eventRequest(t, handler, http.MethodGet, raw(infix)); w.Code != http.StatusServiceUnavailable ||
		w.Body.String() != "archive unavailable\n" || w.Header().Get("Bog-Next-Cursor") != "" {
		t.Fatalf("corrupt local pruning index = %d %q %v", w.Code, w.Body, w.Header())
	}
	t.Logf("archived %d rows in %d object bytes, selective raw read %d B", receipt.ArchivedRows, storedBytes, rawBytes)
}

// TestRemoteSearchQualification runs the frozen data-plane probes against
// fresh Bog processes and DuckDB 1.4.3. The runner supplies the public fixture,
// the DuckDB Python module and httpfs, and the release binaries.
func TestRemoteSearchQualification(t *testing.T) {
	if os.Getenv("BOG_O3_QUALIFY") != "1" {
		t.Skip("set BOG_O3_QUALIFY=1 to run the frozen O3 workloads")
	}
	binary := os.Getenv("BOG_O3_CANDIDATE")
	if binary == "" {
		binary = buildVolumeTestBinary(t)
	}
	binaryDigest, err := os.ReadFile(binary)
	requireCheckpointOK(t, err)
	t.Logf("Bog binary SHA-256 %x", sha256.Sum256(binaryDigest))

	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	t.Run("J1-Loghub", func(t *testing.T) {
		rows := readO3Loghub(t)
		runO3Cold(t, binary, rows, 1000, loghubO3Probes(t, rows), true)
	})
	t.Run("J2-security", func(t *testing.T) {
		rows, hashes := o3SecurityRows(16_384, false)
		runO3Cold(t, binary, rows, 256, securityO3Probes(rows, hashes), false)
	})
	t.Run("J3-live", func(t *testing.T) {
		rows, hashes := o3SecurityRows(8192, true)
		var probes []o3Probe
		for k := range 20 {
			i := 128 + 128*k
			probes = append(probes,
				o3EventProbe(rows[i], url.Values{"class_uid": {"3002"}, "user.name": {"u" + hashes[i]}}),
				o3EventProbe(rows[i+1], url.Values{"class_uid": {"1007"}, "process.cmd_line": {"stat /srv/" + hashes[i+1]}}))
		}
		baseline := os.Getenv("BOG_O3_V80")
		if baseline == "" {
			t.Fatal("BOG_O3_V80 must point to a built v8.0.0 binary")
		}
		old := measureO3Live(t, baseline, rows, probes)
		got := measureO3Live(t, binary, rows, probes)
		t.Logf("J3 ACK rows/s Bog %.0f, v8.0.0 %.0f; full-body p95 Bog %s, v8.0.0 %s; primed p95 hit %s, miss %s",
			got.rate, old.rate, got.full, old.full, got.hit, got.miss)
		if got.rate < old.rate || got.full >= 10*time.Millisecond || got.full >= old.full {
			t.Errorf("J3 requires ACK rate >= v8.0.0 and full-body p95 below both 10 ms and v8.0.0")
		}
		if got.hit >= time.Millisecond || got.miss >= time.Millisecond {
			t.Errorf("J3 requires separate primed hit and miss p95 below 1 ms")
		}
	})
}

// Restart a store offloaded by each prior search-index writer. The candidate
// must use their authenticated negative probes without rewriting placement.
func TestRemoteSearchIndexUpgrade(t *testing.T) {
	for _, version := range []string{"V2", "V3"} {
		t.Run(version, func(t *testing.T) {
			old, candidate := os.Getenv("BOG_O3_INDEX_"+version), os.Getenv("BOG_O3_CANDIDATE")
			if old == "" || candidate == "" {
				t.Skip("set BOG_O3_INDEX_" + version + " and BOG_O3_CANDIDATE to built binaries")
			}
			t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
			t.Setenv("AWS_SESSION_TOKEN", "archive-token")
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("BOG_CAPACITY_CONTROL", "")
			objects := &searchObjectServer{archiveObjectServer: &archiveObjectServer{t: t, objects: make(map[string][]byte)}}
			server := httptest.NewServer(objects)
			defer server.Close()
			ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
			defer stop()
			dir := privateDataDir(t)
			flag := "-archive-url=" + server.URL + "/logs/test"
			p, client := startO3Bog(t, ctx, old, dir, flag)
			rows, hashes := o3SecurityRows(128, false)
			o3SeedProcess(t, ctx, p, dir, client, rows, len(rows))
			o3Checkpoint(t, ctx, client, len(rows))
			end := eventEpoch.AddDate(0, 0, 1)
			_, data := client.expectResponseContext(t, ctx, http.MethodPost,
				"/archive/offload?before="+url.QueryEscape(end.Format(time.RFC3339Nano)), "", http.StatusOK)
			var receipt history.ArchiveReceipt
			requireCheckpointOK(t, json.Unmarshal(data, &receipt))
			if receipt.ArchivedRows != uint64(len(rows)) {
				t.Fatalf("old binary archived %d rows, want %d", receipt.ArchivedRows, len(rows))
			}
			stopO3Bog(t, p)
			objects.takeTraffic()
			p, client = startO3Bog(t, ctx, candidate, dir, flag)
			if traffic := objects.takeTraffic(); traffic.body != 0 {
				t.Fatalf("restart transferred object bodies: %+v", traffic)
			}
			probe := o3EventProbe(rows[2], url.Values{
				"class_uid": {"1007"}, "process.cmd_line": {"stat /srv/" + hashes[2]}, "actor.user.uid": {"1000"},
			})
			_, data = client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+probe.Params.Encode(), "", http.StatusOK)
			requireEventRows(t, bytes.NewReader(data), probe.Want...)
			if traffic := objects.takeTraffic(); traffic.ranges == 0 || traffic.largest > 256<<10 {
				t.Fatalf("old index did not resolve the captured original through bounded reads: %+v", traffic)
			}
			probe.Params.Set("process.cmd_line", "missing exact command")
			_, data = client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+probe.Params.Encode(), "", http.StatusOK)
			requireEventRows(t, bytes.NewReader(data))
			if traffic := objects.takeTraffic(); traffic.body != 0 {
				t.Fatalf("old index miss transferred object bodies: %+v", traffic)
			}
			stopO3Bog(t, p)
		})
	}
}

type o3Probe struct {
	Params url.Values
	Want   []store.Row
}

type o3Family struct {
	name   string
	events bool
	probes []o3Probe
}

func o3Bounds(lo, hi time.Time) url.Values {
	return url.Values{"start": {lo.Format(time.RFC3339Nano)}, "end": {hi.Format(time.RFC3339Nano)}}
}

func o3EventProbe(row store.Row, filter url.Values) o3Probe {
	filter.Set("start", eventEpoch.Format(time.RFC3339Nano))
	filter.Set("end", eventEpoch.AddDate(0, 0, 1).Format(time.RFC3339Nano))
	return o3Probe{Params: filter, Want: []store.Row{row}}
}

func o3SecurityRows(n int, live bool) ([]store.Row, []string) {
	rows, hashes := make([]store.Row, n), make([]string, n)
	for i := range rows {
		h := fmt.Sprintf("%x", sha256.Sum256([]byte(strconv.Itoa(i))))
		hashes[i] = h
		ip := fmt.Sprintf("192.0.2.%d", 1+i%254)
		var line string
		switch {
		case live && i%2 == 0:
			line = fmt.Sprintf("Jan 2 00:00:00 edge sshd[42]: Accepted password for u%s from 192.0.2.8 port 2222 ssh2", h)
		case live:
			line = fmt.Sprintf(`type=USER_CMD cmd="stat /srv/%s" auid=1000 res=success`, h)
		case i%4 < 2:
			status := [...]string{"Accepted", "Failed"}[i%4]
			line = fmt.Sprintf("Jan 2 00:00:00 edge sshd[%d]: %s password for u%s from %s port 2222 ssh2", i+42, status, h, ip)
		case i%4 == 2:
			line = fmt.Sprintf(`type=USER_CMD cmd="stat /srv/%s" auid=1000 addr=%s res=success`, h, ip)
		default:
			line = fmt.Sprintf("type=ADD_USER acct=u%s id=%d auid=0 addr=%s res=success", h, i+1000, ip)
		}
		rows[i] = store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Millisecond), Line: line}
	}
	return rows, hashes
}

func securityO3Probes(rows []store.Row, hashes []string) []o3Family {
	families := []o3Family{
		{name: "raw-hit"}, {name: "raw-miss"}, {name: "raw-window"},
		{name: "ssh-accepted", events: true}, {name: "ssh-failed", events: true},
		{name: "audit-command", events: true}, {name: "audit-account", events: true},
	}
	for k := range 20 {
		i := 128 + 736*k
		for family, literal := range []string{hashes[i][8:24], "!bog84miss!" + hashes[i][8:24]} {
			params := o3Bounds(eventEpoch, eventEpoch.AddDate(0, 0, 1))
			params.Set("contains", literal)
			p := o3Probe{Params: params}
			if family == 0 {
				p.Want = rows[i : i+1]
			}
			families[family].probes = append(families[family].probes, p)
		}
		families[2].probes = append(families[2].probes, o3Probe{
			Params: o3Bounds(rows[i-50].TS, rows[i+50].TS), Want: rows[i-50 : i+50],
		})
		for r, filter := range []url.Values{
			{"class_uid": {"3002"}, "status_id": {"1"}, "user.name": {"u" + hashes[i]}},
			{"class_uid": {"3002"}, "status_id": {"2"}, "user.name": {"u" + hashes[i+1]}},
			{"class_uid": {"1007"}, "process.cmd_line": {"stat /srv/" + hashes[i+2]}, "actor.user.uid": {"1000"}},
			{"class_uid": {"3001"}, "user.name": {"u" + hashes[i+3]}, "user.uid": {strconv.Itoa(i + 3 + 1000)}, "activity_id": {"1"}},
		} {
			families[r+3].probes = append(families[r+3].probes, o3EventProbe(rows[i+r], filter))
		}
	}
	return families
}

const o3LoghubSHA = "74506c99456e685f62381259f6e9b46638117b3bedb0368f1966084f752dee13"

func readO3Loghub(t *testing.T) []store.Row {
	t.Helper()
	name := os.Getenv("BOG_O3_LOGHUB")
	if name == "" {
		t.Fatal("BOG_O3_LOGHUB must point to the frozen mixed Loghub NDJSON")
	}
	f, err := os.Open(name)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, f.Close()) }()
	digest := sha256.New()
	d := json.NewDecoder(io.TeeReader(f, digest))
	rows := make([]store.Row, 0, 1_000_000)
	for d.More() {
		var row store.Row
		requireCheckpointOK(t, d.Decode(&row))
		rows = append(rows, row)
	}
	if err := d.Decode(new(store.Row)); err != io.EOF {
		t.Fatalf("Loghub fixture end: %v", err)
	}
	if len(rows) != 1_000_000 || fmt.Sprintf("%x", digest.Sum(nil)) != o3LoghubSHA {
		t.Fatalf("unexpected Loghub fixture: rows=%d SHA-256=%x", len(rows), digest.Sum(nil))
	}
	t.Logf("Loghub fixture %s with %d rows", o3LoghubSHA, len(rows))
	return rows
}

func loghubO3Probes(t *testing.T, rows []store.Row) []o3Family {
	t.Helper()
	start, end := eventEpoch.AddDate(0, 0, -1), eventEpoch.AddDate(0, 0, 1)
	raw, event := o3Family{name: "raw"}, o3Family{name: "ocsf", events: true}
	for k := 4; k <= 39; k++ {
		batch := 25 * k
		literal, user := fmt.Sprintf(" rarebog83%d", batch), fmt.Sprintf("witness%d", batch)
		ssh, apache := rows[batch*1000], rows[batch*1000+201]
		if !strings.HasSuffix(apache.Line, literal) || !strings.Contains(ssh.Line, " for "+user+" from ") {
			t.Fatalf("fixture has wrong witnesses for batch %d", batch)
		}
		p := o3Bounds(start, end)
		p.Set("contains", literal)
		raw.probes = append(raw.probes, o3Probe{Params: p, Want: []store.Row{apache}})
		p = o3Bounds(start, end)
		p.Set("class_uid", "3002")
		p.Set("user.name", user)
		event.probes = append(event.probes, o3Probe{Params: p, Want: []store.Row{ssh}})
	}
	return []o3Family{raw, event}
}

func startO3Bog(t *testing.T, ctx context.Context, binary, dir string, args ...string) (*child, serviceClient) {
	t.Helper()
	addr, client := startupTestAddress(t)
	client.http.Transport = &http.Transport{MaxIdleConnsPerHost: 8}
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "", append([]string{"-ocsf=true"}, args...)...)
	t.Cleanup(func() {
		if t.Failed() && !p.reaped {
			t.Logf("Bog %s (%s) before harness teardown: %s\noutput: %s",
				filepath.Base(binary), addr, o3ChildState(p), p.logs.String())
		}
	})
	boot, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, boot, client, p, addr.Port)
	_, body := client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
	assertServiceReadiness(t, body, true, "ready", "")
	return p, client
}

func stopO3Bog(t *testing.T, p *child) {
	t.Helper()
	if err := p.signalAndWait(t, syscall.SIGTERM, 3*time.Second); err != nil {
		t.Fatalf("stop Bog: %v\n%s", err, p.logs.String())
	}
}

func o3ChildState(p *child) string {
	if p == nil {
		return "in-process trace listener"
	}
	if p.reaped {
		return fmt.Sprintf("PID %d already reaped", p.cmd.Process.Pid)
	}
	select {
	case err := <-p.done:
		p.reaped = true
		return fmt.Sprintf("PID %d exited before teardown: %v", p.cmd.Process.Pid, err)
	default:
		return fmt.Sprintf("no PID %d exit observed before teardown", p.cmd.Process.Pid)
	}
}

// TestExactEventLoghubIntakeTrace runs this same seed loop under go test
// -trace to correlate HTTP batches with WAL sync and checkpoint regions.
func o3SeedProcess(t *testing.T, ctx context.Context, p *child, dir string, client serviceClient, rows []store.Row, batchSize int) (elapsed, slowest time.Duration) {
	t.Helper()
	batches := make([]string, 0, (len(rows)+batchSize-1)/batchSize)
	for batch := range slices.Chunk(rows, batchSize) {
		var payload strings.Builder
		encoder := json.NewEncoder(&payload)
		encoder.SetEscapeHTML(false)
		for _, row := range batch {
			requireCheckpointOK(t, encoder.Encode(row))
		}
		batches = append(batches, payload.String())
	}
	const writers = 8
	start := make(chan struct{})
	var began time.Time
	phaseDeadline, _ := ctx.Deadline()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	tracing := trace.IsEnabled()
	var acked atomic.Int64
	failures := make(chan error)
	var firstFailure sync.Once
	results := make(chan time.Duration, writers)
	for writer := range writers {
		go func() {
			var slowest time.Duration
			defer func() { results <- slowest }()
			<-start
			for i := writer; i < len(batches); i += writers {
				sent := time.Now()
				if tracing {
					trace.Logf(ctx, "o3.seed.post", "batch=%d bytes=%d", i, len(batches[i]))
				}
				writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				postDeadline, _ := writeCtx.Deadline()
				result, err := recoveryRequest(writeCtx, client, http.MethodPost, "/ingest", "", batches[i])
				ended := time.Now()
				cancel()
				took := ended.Sub(sent)
				slowest = max(slowest, took)
				if err != nil || result.status != http.StatusNoContent || len(result.body) != 0 {
					firstFailure.Do(func() {
						exchange := fmt.Errorf("first failed POST /ingest: batch %d (%d bytes, SHA-256 %x), sent %s into phase, elapsed %s, POST deadline %s, phase budget remaining %s: HTTP %d %q (%v)",
							i, len(batches[i]), sha256.Sum256([]byte(batches[i])), sent.Sub(began), took, postDeadline.Format(time.RFC3339Nano),
							phaseDeadline.Sub(ended), result.status, result.body, err)
						trace.Log(ctx, "o3.seed.failed", exchange.Error())
						failures <- exchange
					})
					return
				}
				acked.Add(int64(min(batchSize, len(rows)-i*batchSize)))
				if tracing {
					trace.Logf(ctx, "o3.seed.ack", "batch=%d elapsed=%s", i, took)
				}
			}
		}()
	}
	began = time.Now()
	close(start)
	for pending := writers; pending > 0; {
		select {
		case elapsed := <-results:
			slowest = max(slowest, elapsed)
			pending--
		case err := <-failures:
			state := o3ChildState(p)
			received := acked.Load()
			markers := o3CommitMarkers(dir)
			stop()
			for range pending {
				<-results
			}
			var logs string
			if p != nil {
				logs = p.logs.String()
			}
			t.Fatalf("%v\nreceived %d/%d durable ACK rows at observation\n%s\n%s\nBog output: %s",
				err, received, len(rows), state, markers, logs)
		}
	}
	return time.Since(began), slowest
}

func o3CommitMarkers(dir string) string {
	var state []string
	for _, name := range []string{"bog.authority", "bog.commit"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			state = append(state, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		state = append(state, fmt.Sprintf("%s: %q", name, data))
	}
	return strings.Join(state, "\n")
}

func o3Checkpoint(t *testing.T, ctx context.Context, client serviceClient, want int) {
	t.Helper()
	waitPackedCondition(t, ctx, func() bool {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, header, body).Rows == uint64(want)
	})
}

func runO3Cold(t *testing.T, binary string, rows []store.Row, batchSize int, families []o3Family, loghub bool) {
	t.Helper()
	parquet := prepareO3Parquet(t, rows, loghub)
	objects := &searchObjectServer{
		archiveObjectServer: &archiveObjectServer{t: t, objects: make(map[string][]byte)},
		parquet:             http.StripPrefix("/logs/parquet/", http.FileServer(http.Dir(parquet))),
	}
	server := httptest.NewServer(objects)
	defer server.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	dir, end := privateDataDir(t), eventEpoch.AddDate(0, 0, 1)
	p, client := startO3Bog(t, ctx, binary, dir, "-archive-url", server.URL+"/logs/test")
	receiptTime, slowestPost := o3SeedProcess(t, ctx, p, dir, client, rows, batchSize)
	checkpointLimit, offloadLimit := 8*time.Second, 8*time.Second
	if loghub {
		checkpointLimit, offloadLimit = 20*time.Second, 25*time.Second
	}
	checkpointStart := time.Now()
	func() {
		cover, stop := context.WithTimeout(ctx, checkpointLimit)
		defer stop()
		o3Checkpoint(t, cover, client, len(rows))
	}()
	t.Logf("intake=%s rate=%.0f rows/s, max POST=%s, checkpoint phase=%s rows=%d",
		receiptTime, float64(len(rows))/receiptTime.Seconds(), slowestPost, time.Since(checkpointStart), len(rows))
	checkPackedVmHWM(t, p, 0)
	stopO3Bog(t, p)
	pre, _ := packedAllocation(t, dir)
	if loghub && receiptTime > 5*time.Second {
		t.Errorf("intake phase exceeded 5s: %s", receiptTime)
	}
	p, client = startO3Bog(t, ctx, binary, dir, "-archive-url", server.URL+"/logs/test")
	offloadStart := time.Now()
	client.http.Timeout = offloadLimit
	_, body := client.expectResponseContext(t, ctx, http.MethodPost, "/archive/offload?before="+url.QueryEscape(end.Format(time.RFC3339Nano)), "", http.StatusOK)
	var receipt history.ArchiveReceipt
	requireCheckpointOK(t, json.Unmarshal(body, &receipt))
	if receipt != (history.ArchiveReceipt{NewRows: uint64(len(rows)), ArchivedRows: uint64(len(rows))}) {
		t.Fatalf("offload receipt = %+v", receipt)
	}
	t.Logf("offload phase=%s", time.Since(offloadStart))
	checkPackedVmHWM(t, p, 0)
	stopO3Bog(t, p)

	var stored int64
	objects.mu.Lock()
	for _, object := range objects.objects {
		stored += int64(len(object))
	}
	objects.mu.Unlock()
	objects.takeTraffic()
	p, client = startO3Bog(t, ctx, binary, dir, "-archive-url", server.URL+"/logs/test")
	local, _ := packedAllocation(t, dir)
	indexBytes := o3IndexAllocation(t, dir)
	t.Logf("allocation pre=%d local=%d indexes=%d objects=%d bytes", pre, local, indexBytes, stored)
	if indexBytes == 0 || local*4 > pre {
		t.Errorf("archive allocation must include search indexes and fit in 25%% of pre-offload local allocation")
	}
	if loghub && local+stored > pre {
		t.Errorf("local plus objects = %d bytes, pre-offload ceiling %d", local+stored, pre)
	}
	for i, family := range families {
		if i != 0 {
			p, client = startO3Bog(t, ctx, binary, dir, "-archive-url", server.URL+"/logs/test")
		}
		startup := objects.takeTraffic()
		if startup.body != 0 {
			t.Errorf("%s startup transferred %d body bytes in %d S3 requests", family.name, startup.body, startup.requests)
		}
		// Only misses can safely skip every required range.
		var hold *searchRangeHold
		if family.name != "raw-miss" {
			hold = &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
			objects.hold.Store(hold)
		}
		p95 := eventP95(o3Sample(t, ctx, client, family, end.Add(time.Duration(i)*time.Hour), hold))
		bog := objects.takeTraffic()
		if hold != nil && (bog.ranges == 0 || bog.ranged == 0 || bog.largest > 256<<10 || bog.ranged > bog.body) {
			t.Errorf("%s invalid archive range coverage: %+v", family.name, bog)
		}
		if p95 >= time.Second {
			t.Errorf("%s full-body p95 = %s, ceiling 1s", family.name, p95)
		}
		var peakLimit uint64
		if loghub {
			peakLimit = 128 << 10
		}
		checkPackedVmHWM(t, p, peakLimit)
		stopO3Bog(t, p)
		duck := measureO3Parquet(t, ctx, parquet, server.URL, family, loghub)
		comparator := objects.takeTraffic()
		if comparator.body == 0 || duck != len(family.probes) {
			t.Fatalf("%s DuckDB did not read the matched probe set: probes=%d traffic=%+v", family.name, duck, comparator)
		}
		t.Logf("%s startup=%d B, Bog=%d B (%d verified-range bytes, %d other response bytes, %d ranges, max=%d B), DuckDB=%d B, ratio=%.3f%%, full-body p95=%s",
			family.name, startup.body, bog.body, bog.ranged, bog.metadataBytes(), bog.ranges, bog.largest, comparator.body,
			100*float64(bog.body)/float64(comparator.body), p95)
		if loghub && bog.body*10 > comparator.body || !loghub && bog.body >= comparator.body {
			t.Errorf("%s S3 response bodies exceed the matched Parquet budget", family.name)
		}
	}
	if !loghub {
		baseline := os.Getenv("BOG_O3_V83")
		if baseline == "" {
			t.Fatal("BOG_O3_V83 must point to a built v8.3.0 binary")
		}
		baselineTime, baselineBytes, baselineP95 := measureO3Local(t, ctx, baseline, rows, batchSize, families)
		localTime, localBytes, localP95 := measureO3Local(t, ctx, binary, rows, batchSize, families)
		t.Logf("J2 local ACK rows/s Bog %.0f, v8.3.0 %.0f; Bog %d B, v8.3.0 %d B",
			float64(len(rows))/localTime.Seconds(), float64(len(rows))/baselineTime.Seconds(), localBytes, baselineBytes)
		if localTime > baselineTime || localBytes > baselineBytes || local+stored > baselineBytes {
			t.Errorf("J2 intake or allocation trails v8.3.0")
		}
		for i, family := range families {
			t.Logf("%s local full-body p95 Bog %s, v8.3.0 %s", family.name, localP95[i], baselineP95[i])
			if localP95[i] > baselineP95[i] {
				t.Errorf("%s local full-body p95 trails v8.3.0", family.name)
			}
		}
	}
}

func measureO3Local(t *testing.T, ctx context.Context, binary string, rows []store.Row, batchSize int, families []o3Family) (time.Duration, int64, []time.Duration) {
	t.Helper()
	dir := privateDataDir(t)
	p, client := startO3Bog(t, ctx, binary, dir)
	elapsed, _ := o3SeedProcess(t, ctx, p, dir, client, rows, batchSize)
	func() {
		cover, stop := context.WithTimeout(ctx, 8*time.Second)
		defer stop()
		o3Checkpoint(t, cover, client, len(rows))
	}()
	stopO3Bog(t, p)
	allocated, _ := packedAllocation(t, dir)
	p, client = startO3Bog(t, ctx, binary, dir)
	p95 := make([]time.Duration, len(families))
	for i, family := range families {
		p95[i] = eventP95(o3Sample(t, ctx, client, family, time.Time{}, nil))
	}
	stopO3Bog(t, p)
	return elapsed, allocated, p95
}

func o3IndexAllocation(t *testing.T, dir string) int64 {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.remote-search-*"))
	requireCheckpointOK(t, err)
	var bytes int64
	for _, path := range paths {
		info, err := os.Stat(path)
		requireCheckpointOK(t, err)
		bytes += info.Sys().(*syscall.Stat_t).Blocks * 512
	}
	return bytes
}

type o3LiveTiming struct {
	rate            float64
	full, hit, miss time.Duration
}

func measureO3Live(t *testing.T, binary string, rows []store.Row, hits []o3Probe) o3LiveTiming {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	dir := privateDataDir(t)
	p, client := startO3Bog(t, ctx, binary, dir)
	seed, _ := o3SeedProcess(t, ctx, p, dir, client, rows, 256)
	family := o3Family{name: "live", events: true, probes: make([]o3Probe, 0, 2*len(hits))}
	for _, hit := range hits {
		params, err := url.ParseQuery(hit.Params.Encode())
		requireCheckpointOK(t, err)
		for _, field := range []string{"user.name", "process.cmd_line"} {
			if value := params.Get(field); value != "" {
				params.Set(field, "missing-"+value)
			}
		}
		family.probes = append(family.probes, hit, o3Probe{Params: params})
	}
	full := o3Sample(t, ctx, client, family, eventEpoch.AddDate(0, 0, 1), nil)
	primed := o3Sample(t, ctx, client, family, eventEpoch.AddDate(0, 0, 2), nil)
	hitTimes, missTimes := make([]time.Duration, 0, len(hits)), make([]time.Duration, 0, len(hits))
	for i, took := range primed {
		if len(family.probes[i].Want) != 0 {
			hitTimes = append(hitTimes, took)
		} else {
			missTimes = append(missTimes, took)
		}
	}
	checkPackedVmHWM(t, p, 0)
	stopO3Bog(t, p)
	return o3LiveTiming{rate: float64(len(rows)) / seed.Seconds(), full: eventP95(full),
		hit: eventP95(hitTimes), miss: eventP95(missTimes)}
}

func o3Sample(t *testing.T, ctx context.Context, client serviceClient, family o3Family, hotStart time.Time, hold *searchRangeHold) []time.Duration {
	t.Helper()
	var acks <-chan time.Time
	if !hotStart.IsZero() {
		stream, finish := o3Pace(ctx, client, hotStart)
		acks = stream
		defer func() { requireCheckpointOK(t, finish()) }()
	}
	samples := make([]time.Duration, 0, len(family.probes))
	path := "/query?"
	if family.events {
		path = "/events?"
	}
	sampling := time.NewTicker(2 * time.Millisecond)
	defer sampling.Stop()
	var sawACK bool
	for i, probe := range family.probes {
		select {
		case <-sampling.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		reply, took, overlapped := o3Read(t, ctx, client, path+probe.Params.Encode(), hold, acks)
		hold = nil
		sawACK = sawACK || overlapped
		if reply.status != http.StatusOK || reply.header.Get("Bog-Next-Cursor") != "" {
			t.Fatalf("%s probe %d = %d %v %s", family.name, i, reply.status, reply.header, reply.body)
		}
		if family.events {
			requireEventRows(t, strings.NewReader(reply.body), probe.Want...)
		} else {
			requireRawEventRows(t, strings.NewReader(reply.body), probe.Want)
		}
		samples = append(samples, took)
	}
	if acks != nil && !sawACK {
		t.Fatal("no local ingest receipts during query sampling")
	}
	return samples
}

func o3Pace(ctx context.Context, client serviceClient, hotStart time.Time) (<-chan time.Time, func() error) {
	ctx, stop := context.WithCancel(ctx)
	acks, finished := make(chan time.Time, 1), make(chan error, 1)
	go func() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-tick.C:
			case <-ctx.Done():
				finished <- nil
				return
			}
			batch := []store.Row{{TS: hotStart.Add(time.Duration(i) * time.Second), Line: fmt.Sprintf("hot-%d", i)}}
			result, err := recoveryRequest(ctx, client, http.MethodPost, "/ingest", "", string(encodePackedJourneyBatch(batch)))
			if err != nil || result.status != http.StatusNoContent || len(result.body) != 0 {
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					finished <- nil
				} else {
					finished <- fmt.Errorf("paced ingest = %d %q %v", result.status, result.body, err)
				}
				return
			}
			select {
			case acks <- time.Now():
			default:
			}
		}
	}()
	return acks, func() error {
		stop()
		return <-finished
	}
}

func o3Read(t *testing.T, ctx context.Context, client serviceClient, path string, hold *searchRangeHold, acks <-chan time.Time) (recoveryResponse, time.Duration, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	began := time.Now()
	type answer struct {
		result recoveryResponse
		err    error
		took   time.Duration
	}
	read := func() answer {
		result, err := recoveryRequest(ctx, client, http.MethodGet, path, "", "")
		return answer{result, err, time.Since(began)}
	}
	if hold == nil {
		reply := read()
		requireCheckpointOK(t, reply.err)
		select {
		case <-acks:
			return reply.result, reply.took, true
		default:
			return reply.result, reply.took, false
		}
	}
	done := make(chan answer, 1)
	go func() { done <- read() }()
	func() {
		defer close(hold.release)
		select {
		case <-hold.started:
		case reply := <-done:
			t.Fatalf("completed before required GET: %v (HTTP %d)", reply.err, reply.result.status)
		case <-ctx.Done():
			t.Fatal("did not dispatch a required GET")
		}
		heldAt := time.Now()
		wait, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		for {
			select {
			case ack := <-acks:
				if ack.After(heldAt) {
					return
				}
			case <-wait.Done():
				t.Fatal("required GET did not overlap a local 204 within 250 ms")
			}
		}
	}()
	reply := <-done
	requireCheckpointOK(t, reply.err)
	return reply.result, reply.took, true
}

func prepareO3Parquet(t *testing.T, rows []store.Row, loghub bool) string {
	t.Helper()
	dir := t.TempDir()
	f, err := os.CreateTemp(t.TempDir(), "o3-input-*.ndjson")
	requireCheckpointOK(t, err)
	w := bufio.NewWriter(f)
	encode := json.NewEncoder(w)
	type parquetRow struct {
		store.Row
		Class    int    `json:"class_uid,omitempty"`
		Status   int    `json:"status_id,omitempty"`
		User     string `json:"user.name,omitempty"`
		Command  string `json:"process.cmd_line,omitempty"`
		Actor    string `json:"actor.user.uid,omitempty"`
		UID      string `json:"user.uid,omitempty"`
		Activity int    `json:"activity_id,omitempty"`
	}
	err = func() error {
		for _, row := range rows {
			entry := parquetRow{Row: row}
			if event, ok := ingest.ProjectEvent(row.Line); ok && (!loghub || event.ClassUID == ingest.Authentication) {
				entry.Class, entry.Status, entry.User = event.ClassUID, event.Status, event.User
				entry.Command, entry.Actor, entry.UID, entry.Activity = event.CommandLine, event.ActorUID, event.UserUID, event.ActivityID
			}
			if err := encode.Encode(entry); err != nil {
				return err
			}
		}
		return w.Flush()
	}()
	requireCheckpointOK(t, errors.Join(err, f.Close()))
	output := runO3DuckDB(t, t.Context(), nil, "pack", f.Name(), dir, strconv.FormatBool(loghub))
	t.Logf("DuckDB 1.4.3 parquet files: %s", strings.TrimSpace(string(output)))
	return dir
}

func measureO3Parquet(t *testing.T, ctx context.Context, dir, endpoint string, family o3Family, loghub bool) int {
	t.Helper()
	input, err := json.Marshal(family.probes)
	requireCheckpointOK(t, err)
	output := runO3DuckDB(t, ctx, input, "query", strings.TrimPrefix(endpoint, "http://"), dir, strconv.FormatBool(loghub))
	n, err := strconv.Atoi(strings.TrimSpace(string(output)))
	requireCheckpointOK(t, err)
	return n
}

func runO3DuckDB(t *testing.T, ctx context.Context, input []byte, args ...string) []byte {
	t.Helper()
	command := exec.CommandContext(ctx, "python3", append([]string{"-c", o3DuckDB}, args...)...)
	command.Stdin = bytes.NewReader(input)
	out, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("DuckDB %s: %v\n%s", args[0], err, out)
	}
	return out
}

const o3DuckDB = `
import datetime as dt
import json
import os
from pathlib import Path
import sys
import duckdb

mode, source, directory, loghub = sys.argv[1:]
assert duckdb.__version__ == '1.4.3', duckdb.__version__
db = duckdb.connect(config={'threads': 1, 'TimeZone': 'UTC'})
strings = ['user.name', 'process.cmd_line', 'actor.user.uid', 'user.uid']
numbers = ['class_uid', 'status_id', 'activity_id']
fields = ['class_uid', 'user.name', 'status_id'] if loghub == 'true' else numbers + strings
columns = {'ts': 'TIMESTAMPTZ', 'line': 'VARCHAR'} | {
    name: 'VARCHAR' if name in strings else 'INTEGER' for name in fields
}
def literal(value):
    return "'" + value.replace("'", "''") + "'"

if mode == 'pack':
    db.read_json(source, format='newline_delimited', columns=columns).create_view('logs')
    paths = []
    for day, in db.execute('SELECT DISTINCT CAST(ts AS DATE) FROM logs ORDER BY 1').fetchall():
        file = str(Path(directory) / (day.isoformat() + '.parquet'))
        # Every input timestamp is unique, so ts order is also ts,input order.
        db.execute("""COPY (SELECT * FROM logs WHERE CAST(ts AS DATE) = ? ORDER BY ts)
                      TO """ + literal(file) + " (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384)", [day])
        paths.append((day.isoformat(), Path(file).stat().st_size))
    print(paths)
else:
    extension = os.environ.get('BOG_O3_HTTPFS')
    if extension:
        db.execute("LOAD " + literal(extension))
    else:
        db.execute('LOAD httpfs')
    for cache in ('enable_object_cache', 'enable_http_metadata_cache', 'enable_external_file_cache'):
        db.execute('SET ' + cache + ' = false')
    db.execute("""CREATE SECRET (TYPE S3, KEY_ID 'archive-key', SECRET 'archive-secret',
                                SESSION_TOKEN 'archive-token', ENDPOINT """ + literal(source) + """,
                                URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    files = sorted(Path(directory).glob('*.parquet'))
    probes = json.load(sys.stdin)
    for probe in probes:
        params = {k: v[0] for k, v in probe['Params'].items()}
        lo, hi = (dt.datetime.fromisoformat(params[k]) for k in ('start', 'end'))
        inputs = ['s3://logs/parquet/' + file.name for file in files
                  if lo.date() <= dt.date.fromisoformat(file.stem) <= (hi-dt.timedelta(microseconds=1)).date()]
        predicates, bindings = ['ts >= ?', 'ts < ?'], [inputs, lo, hi]
        for key, value in params.items():
            if key == 'contains':
                predicates.append('contains(line, ?)')
                bindings.append(value)
            elif key in fields:
                predicates.append('"' + key + '" = ?')
                bindings.append(int(value) if key in numbers else value)
            else:
                assert key in ('start', 'end'), key
        result = db.execute('SELECT epoch_us(ts), line FROM read_parquet(?) WHERE ' +
                            ' AND '.join(predicates) + ' ORDER BY ts', bindings).fetchall()
        epoch = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
        tick = dt.timedelta(microseconds=1)
        want = [((dt.datetime.fromisoformat(row['ts']) - epoch) // tick, row['line']) for row in (probe['Want'] or [])]
        assert result == want, (params, len(result), len(want))
    print(len(probes))
`
