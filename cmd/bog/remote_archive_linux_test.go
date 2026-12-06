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
	"io/fs"
	"maps"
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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

type archiveObjectServer struct {
	t                  *testing.T
	mu                 sync.Mutex
	objects            map[string][]byte
	requestedRanges    map[string]map[string]bool
	putCount, getCount int
	bytes              atomic.Uint64
	putTime, rangeTime time.Duration
	putStatus          int
	readStatus         int
	corrupt            bool
	holdReply          chan struct{}
	stored             chan struct{}
}

func (s *archiveObjectServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			s.putTime += time.Since(started)
		case http.MethodGet:
			s.rangeTime += time.Since(started)
		}
	}()
	if !strings.HasPrefix(r.URL.Path, "/logs/test/") ||
		!strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=archive-key/") ||
		r.Header.Get("X-Amz-Security-Token") != "archive-token" {
		s.t.Errorf("unexpected signed request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusForbidden)
		return
	}
	switch r.Method {
	case http.MethodPut:
		b, err := io.ReadAll(io.LimitReader(r.Body, checkpoint.MaxBlockSize+1))
		if err != nil || len(b) > checkpoint.MaxBlockSize || r.Header.Get("If-None-Match") != "*" ||
			r.URL.Path != fmt.Sprintf("/logs/test/%x", sha256.Sum256(b)) {
			s.t.Errorf("invalid conditional upload %d %v", len(b), err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.putCount++
		if status := s.putStatus; status != 0 {
			s.mu.Unlock()
			w.WriteHeader(status)
			return
		}
		if _, exists := s.objects[r.URL.Path]; exists {
			s.mu.Unlock()
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		s.objects[r.URL.Path] = b
		hold, stored := s.holdReply, s.stored
		s.holdReply, s.stored = nil, nil
		s.mu.Unlock()
		if stored != nil {
			close(stored)
			select {
			case <-hold:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		s.mu.Lock()
		s.getCount++
		status, corrupt := s.readStatus, s.corrupt
		b := s.objects[r.URL.Path]
		s.mu.Unlock()
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		if b == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var first, last int
		n, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &first, &last)
		if err != nil || n != 2 || first < 0 || last < first || last >= len(b) || last-first >= history.ArchiveRangeSize {
			s.t.Errorf("invalid range %s", r.Header.Get("Range"))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if s.requestedRanges != nil {
			s.mu.Lock()
			if s.requestedRanges[r.URL.Path] == nil {
				s.requestedRanges[r.URL.Path] = make(map[string]bool)
			}
			s.requestedRanges[r.URL.Path][r.Header.Get("Range")] = true
			s.mu.Unlock()
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(b)))
		w.Header().Set("Content-Length", strconv.Itoa(last-first+1))
		w.WriteHeader(http.StatusPartialContent)
		body := b[first : last+1]
		if corrupt {
			body = bytes.Clone(body)
			body[0] ^= 1
		}
		written, err := w.Write(body)
		s.bytes.Add(uint64(written))
		if err != nil && r.Context().Err() == nil {
			s.t.Errorf("write S3 range: %v", err)
		}
	default:
		s.t.Errorf("unexpected object store method %q", r.Method)
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestPublishArchiveOffloadReceipt(t *testing.T) {
	cleanupErr := errors.New("close retired generation pin")
	installed := history.Generation{Drained: make(chan struct{})}
	for _, tt := range []struct {
		name    string
		receipt history.ArchiveReceipt
		gen     history.Generation
		err     error
		wantErr error
	}{
		{"installed before cleanup error", history.ArchiveReceipt{NewRows: 1, ArchivedRows: 2}, installed, cleanupErr, nil},
		{"failed before installation", history.ArchiveReceipt{}, history.Generation{}, cleanupErr, cleanupErr},
		{"unchanged retry", history.ArchiveReceipt{ArchivedRows: 2}, history.Generation{}, nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			previous := history.Generation{Drained: make(chan struct{})}
			s := &retained{current: previous, wake: make(chan struct{}, 1)}
			receipt, err := s.publishArchiveOffload(t.Context(), func(context.Context) (history.ArchiveReceipt, history.Generation, error) {
				return tt.receipt, tt.gen, tt.err
			})
			if receipt != tt.receipt || !errors.Is(err, tt.wantErr) {
				t.Fatalf("publication result = %+v, %v, want %+v, %v", receipt, err, tt.receipt, tt.wantErr)
			}
			want := previous
			if tt.gen.Drained != nil {
				want = tt.gen
			}
			if s.current != want || (len(s.wake) != 0) != (tt.gen.Drained != nil) {
				t.Fatalf("publication installed wrong generation or wake state, pending wakes = %d", len(s.wake))
			}
		})
	}
}

func TestRemoteArchiveOffloadCaptureAndRecovery(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	dir := privateDataDir(t)
	stored, release := make(chan struct{}), make(chan struct{})
	objects := &archiveObjectServer{t: t, objects: make(map[string][]byte), holdReply: release, stored: stored}
	server := httptest.NewServer(objects)
	defer server.Close()
	defer close(release) // The fake object store can exit even if the test fails early.
	cfg := config{
		dir: dir, archiveURL: server.URL + "/logs/test", maxResponseBytes: httpapi.DefaultQueryMaxResponseBytes,
		queryConcurrency: httpapi.DefaultQueryConcurrency, queryWorkBudget: defaultRetainedQueryWork,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	open := func() (*retained, http.Handler, func()) {
		t.Helper()
		storage, err := openServingStorage(ctx, cfg, nil)
		requireCheckpointOK(t, err)
		s := storage.active
		probe, err := s.root.Open(".")
		requireCheckpointOK(t, err)
		handler, api := newStorageHandler(ctx, cfg, storage, probe, false)
		shut := sync.OnceFunc(func() {
			s.stopMaintenance()
			closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			if err := errors.Join(api.Close(closeCtx), probe.Close(), s.close(closeCtx)); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(shut)
		return s, handler, shut
	}
	s, handler, shut := open()
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	hot := start.Add(time.Hour)
	cold := store.Row{TS: start, Line: "Jan 2 00:00:00 edge sshd[42]: Accepted password for arch84 from 192.0.2.8 port 2222 ssh2"}
	write := func(s *retained, rows []store.Row) {
		t.Helper()
		requireCheckpointOK(t, s.Append(encodePackedJourneyBatch(rows), rows))
	}
	compact := func(s *retained, cutoff uint64) {
		t.Helper()
		s.maintenance.Lock()
		defer s.maintenance.Unlock()
		requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: cutoff}))
	}
	write(s, []store.Row{cold})
	compact(s, 1)
	wire, _, err := s.readManifest(s.manifest)
	requireCheckpointOK(t, err)
	manifest, _, err := checkpoint.DecodeManifest(wire)
	requireCheckpointOK(t, err)
	local := filepath.Join(dir, manifest.Segments[0].Name)

	offloadBefore := func(before time.Time) string {
		return "/archive/offload?before=" + url.QueryEscape(before.Format(time.RFC3339Nano))
	}
	offload := offloadBefore(hot)
	query := func(begin, end time.Time) string {
		return url.Values{"start": {begin.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}}.Encode()
	}
	for _, req := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, offload, http.StatusMethodNotAllowed},
		{http.MethodPost, "/archive/offload", http.StatusBadRequest},
		{http.MethodPost, offload + "&before=invalid", http.StatusBadRequest},
	} {
		if got := eventRequest(t, handler, req.method, req.path); got.Code != req.status {
			t.Fatalf("%s %s = %d %q", req.method, req.path, got.Code, got.Body)
		}
	}
	checkReceipt := func(handler http.Handler, path string, want history.ArchiveReceipt) {
		t.Helper()
		objects.mu.Lock()
		putTime, rangeTime := objects.putTime, objects.rangeTime
		puts, gets := objects.putCount, objects.getCount
		objects.mu.Unlock()
		started := time.Now()
		response := eventRequest(t, handler, http.MethodPost, path)
		var receipt history.ArchiveReceipt
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &receipt) != nil || receipt != want {
			t.Fatalf("offload = %d %q, want %+v", response.Code, response.Body, want)
		}
		objects.mu.Lock()
		defer objects.mu.Unlock()
		if want.NewRows == 0 && (objects.putCount != puts || objects.getCount != gets) {
			t.Fatalf("unchanged cutoff accessed S3, PUTs = %d, GETs = %d", objects.putCount-puts, objects.getCount-gets)
		}
		t.Logf("offload %+v in %s, S3 PUT handling %s, coverage range GET handling %s",
			receipt, time.Since(started), objects.putTime-putTime, objects.rangeTime-rangeTime)
	}
	checkReceipt(handler, offloadBefore(start), history.ArchiveReceipt{})

	// Cancel after S3 persisted the PUT but before Bog can acknowledge or
	// publish placement. Restart must use the sealed local bytes.
	reqCtx, abort := context.WithCancel(ctx)
	defer abort()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(reqCtx, http.MethodPost, offload, nil))
		done <- w
	}()
	select {
	case <-stored:
	case <-ctx.Done():
		abort()
		t.Fatal("upload did not reach S3")
	}
	warm := store.Row{TS: hot, Line: "hot while PUT reply is blocked"}
	ingestCtx, stopIngest := context.WithTimeout(ctx, time.Second)
	defer stopIngest()
	ingested := make(chan *httptest.ResponseRecorder, 1)
	go func(h http.Handler) {
		w := httptest.NewRecorder()
		body := bytes.NewReader(encodePackedJourneyBatch([]store.Row{warm}))
		h.ServeHTTP(w, httptest.NewRequestWithContext(ingestCtx, http.MethodPost, "/ingest", body))
		ingested <- w
	}(handler)
	select {
	case response := <-ingested:
		if response.Code != http.StatusNoContent || response.Body.Len() != 0 {
			t.Fatalf("ingest during PUT = %d %q", response.Code, response.Body)
		}
	case <-ingestCtx.Done():
		t.Fatal("ingest waited for the held PUT reply")
	}
	abort()
	select {
	case response := <-done:
		if response.Code != http.StatusRequestTimeout || response.Body.String() != "request cancelled\n" {
			t.Fatalf("interrupted offload = %d %q", response.Code, response.Body)
		}
	case <-ctx.Done():
		t.Fatal("offload did not cancel")
	}
	shut()
	objects.mu.Lock()
	objects.readStatus = http.StatusServiceUnavailable
	objects.mu.Unlock()
	s, handler, shut = open()
	bounds := query(start, hot.Add(time.Hour))
	got := eventRequest(t, handler, http.MethodGet, "/query?"+bounds)
	requireRawEventRows(t, got.Body, []store.Row{cold, warm})
	unavailable := eventRequest(t, handler, http.MethodPost, offload)
	if unavailable.Code != http.StatusServiceUnavailable || unavailable.Body.String() != "archive unavailable\n" {
		t.Fatalf("retry during outage = %d %q", unavailable.Code, unavailable.Body)
	}
	objects.mu.Lock()
	objects.readStatus, objects.corrupt = 0, true
	objects.mu.Unlock()
	corrupt := eventRequest(t, handler, http.MethodPost, offload)
	if corrupt.Code != http.StatusServiceUnavailable || corrupt.Body.String() != "archive unavailable\n" {
		t.Fatalf("retry with corrupt coverage = %d %q", corrupt.Code, corrupt.Body)
	}
	got = eventRequest(t, handler, http.MethodGet, "/query?"+bounds)
	if got.Code != http.StatusOK {
		t.Fatalf("local query after failed coverage = %d %q", got.Code, got.Body)
	}
	requireRawEventRows(t, got.Body, []store.Row{cold, warm})
	objects.mu.Lock()
	objects.corrupt = false
	objects.mu.Unlock()
	first := eventRequest(t, handler, http.MethodGet, "/query?page=1&limit=1&"+bounds)
	token := first.Header().Get("Bog-Next-Cursor")
	if first.Code != http.StatusOK || token == "" {
		t.Fatalf("opening page = %d %q", first.Code, first.Body)
	}
	checkReceipt(handler, offload, history.ArchiveReceipt{NewRows: 1, ArchivedRows: 1})
	checkReceipt(handler, offload, history.ArchiveReceipt{ArchivedRows: 1})
	requireCheckpointOK(t, s.reclaim(ctx))
	if len(s.retired) != 0 || !s.catalog.HasArchiveRetirements() {
		t.Fatal("expected retirement of only the archived local copy")
	}
	if _, err := os.Stat(local); err != nil {
		t.Fatalf("held local copy: %v", err)
	}
	next := eventRequest(t, handler, http.MethodGet, "/query?cursor="+url.QueryEscape(token)+"&limit=1&"+bounds)
	if next.Code != http.StatusOK {
		t.Fatalf("continuation = %d %q", next.Code, next.Body)
	}
	requireRawEventRows(t, next.Body, []store.Row{warm})
	select {
	case <-s.wake: // Consume the publication wake before exercising cursor release.
	default:
		t.Fatal("archive publication did not wake maintenance")
	}
	del := eventRequest(t, handler, http.MethodDelete, "/query?cursor="+url.QueryEscape(token))
	if del.Code != http.StatusNoContent || del.Body.Len() != 0 {
		t.Fatalf("release = %d %q", del.Code, del.Body)
	}
	if len(s.wake) == 0 {
		t.Fatal("cursor release did not wake archive-only reclamation")
	}
	s.startMaintenance(true)
	waitForArchiveReclaim(t, ctx, local)

	// Interrupt publication before selecting a new checkpoint. Pending
	// cleanup and the next checkpoint both work through an S3 outage.
	objects.mu.Lock()
	objects.readStatus = http.StatusServiceUnavailable
	readsBeforeCleanup := objects.getCount
	objects.mu.Unlock()
	func() {
		s.maintenance.Lock()
		defer s.maintenance.Unlock()
		view, err := s.pin(ctx)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, view.close()) }()
		cutoff, ok := view.tail.Cutoff(2)
		if !ok {
			t.Fatal("missing durable cutoff")
		}
		interrupted := errors.New("interrupt before checkpoint selection")
		_, err = s.publisher.PublishPreparedRecoveryView(ctx, view, cutoff, 2, func(context.Context, checkpoint.PreparedGeneration) error {
			return interrupted
		})
		if !errors.Is(err, checkpoint.ErrPublicationUncertain) || !errors.Is(err, interrupted) {
			t.Fatalf("interrupted publication = %v", err)
		}
		requireCheckpointOK(t, s.finishPublicationCleanup(ctx))
	}()
	compact(s, 2)
	objects.mu.Lock()
	readsAfterCleanup := objects.getCount
	objects.readStatus = 0
	objects.mu.Unlock()
	if readsAfterCleanup != readsBeforeCleanup {
		t.Fatalf("checkpoint recovery and advancement fetched %d object ranges", readsAfterCleanup-readsBeforeCleanup)
	}
	checkReceipt(handler, offload, history.ArchiveReceipt{ArchivedRows: 1})
	_, err = s.exportBackup(ctx, filepath.Join(t.TempDir(), "bundle"))
	requireCheckpointOK(t, err)
	shut()

	objects.mu.Lock()
	startupReads := objects.getCount
	objects.readStatus = http.StatusNotFound
	objects.mu.Unlock()
	s, handler, shut = open()
	defer shut()
	objects.mu.Lock()
	initialReads, puts := objects.getCount, objects.putCount
	objects.mu.Unlock()
	if initialReads != startupReads || puts != 4 {
		t.Fatalf("object calls after recovery, reads %d (before %d), puts %d", initialReads, startupReads, puts)
	}
	events := "/events?class_uid=3002&" + bounds
	archiveQuery := "/query?page=1&" + bounds
	for _, status := range []int{http.StatusNotFound, 0} {
		objects.mu.Lock()
		objects.readStatus, objects.corrupt = status, status == 0
		objects.mu.Unlock()
		for _, p := range []string{archiveQuery, events} {
			response := eventRequest(t, handler, http.MethodGet, p)
			if response.Code != http.StatusServiceUnavailable || response.Body.String() != "archive unavailable\n" ||
				response.Header().Get("Bog-Next-Cursor") != "" {
				t.Fatalf("unavailable %s = %d %q %v", p, response.Code, response.Body, response.Header())
			}
		}
		response := eventRequest(t, handler, http.MethodGet, "/query?"+query(hot, hot.Add(time.Hour)))
		requireRawEventRows(t, response.Body, []store.Row{warm})
	}
	objects.mu.Lock()
	objects.corrupt = false
	objects.mu.Unlock()
	requireRawEventRows(t, eventRequest(t, handler, http.MethodGet, archiveQuery).Body, []store.Row{cold, warm})
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events), cold)

	// Pack enough rows to exercise reopening a remote dictionary.
	rows := make([]store.Row, 512)
	for i := range rows {
		rows[i] = store.Row{TS: hot.Add(time.Second + time.Duration(i)*time.Millisecond),
			Line: fmt.Sprintf("Jan 2 01:00:01 edge sshd[%d]: Accepted password for packedarchive from 192.0.2.8 port 2222 ssh2", i)}
	}
	for batch := range slices.Chunk(rows, 128) {
		write(s, batch)
	}
	compact(s, uint64(2+len(rows)))
	beforePins := archivePinNames(t, dir)
	checkReceipt(handler, offloadBefore(hot.Add(time.Hour)),
		history.ArchiveReceipt{NewRows: uint64(1 + len(rows)), ArchivedRows: uint64(2 + len(rows))})
	afterPins := archivePinNames(t, dir)
	var released int
	for pin := range beforePins {
		if !afterPins[pin] {
			released++
		}
	}
	if released != 1 || len(afterPins) != len(beforePins) {
		t.Fatalf("offload left the unused predecessor pin behind: before %v, after %v", beforePins, afterPins)
	}
	packedBounds := query(rows[311].TS, rows[312].TS)
	requireRawEventRows(t, eventRequest(t, handler, http.MethodGet, "/query?"+packedBounds).Body, rows[311:312])
	requireEvents(t, eventRequest(t, handler, http.MethodGet, "/events?class_uid=3002&user.name=packedarchive&"+packedBounds), rows[311:312]...)
}

func archivePinNames(t *testing.T, dir string) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	requireCheckpointOK(t, err)
	pins := make(map[string]bool)
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".bog-history-pin-") {
			pins[entry.Name()] = true
		}
	}
	return pins
}

func TestRemoteArchiveFirstCoveringCheckpoint(t *testing.T) {
	setRemoteArchiveTestEnv(t)
	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("predecessor pinned=%t", pinned), func(t *testing.T) {
			ctx := t.Context()
			dir := privateDataDir(t)
			storage, err := openServingStorage(ctx, config{dir: dir, archiveURL: "http://127.0.0.1:1/logs/test"}, nil)
			requireCheckpointOK(t, err)
			s := storage.active
			t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
			rows := remoteArchiveJourneyRows(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC))
			for batch := range slices.Chunk(rows, 512) {
				requireCheckpointOK(t, s.Append(encodePackedJourneyBatch(batch), batch))
			}
			var view *retainedView
			if pinned {
				view, err = s.pin(ctx)
				requireCheckpointOK(t, err)
				t.Cleanup(func() { requireCheckpointOK(t, view.close()) })
			}
			// Run one maintenance turn and stop before the next wake. The
			// covering status must account for cleanup in this turn.
			cutoff := uint64(len(rows))
			s.pending, s.requested, s.running = compactionJob{cutoff: cutoff}, cutoff, true
			if !s.maintain(ctx, true, false, nil, &idleObservation{}) {
				t.Fatal("maintenance stopped during checkpoint selection")
			}
			response := httptest.NewRecorder()
			s.checkpointStatusHandler(response, httptest.NewRequest(http.MethodGet, "/checkpointz", nil))
			status := decodeCheckpointStatus(t, response.Header(), response.Body.Bytes())
			baseline := sampleArchiveAllocation(t, ctx, dir, "first covering checkpoint", time.Second, nil)
			logArchiveAllocationChanges(t, "first covering checkpoint", nil, baseline.files)
			traceArchiveCheckpoint(t, dir, "first covering checkpoint", status)
			_, ordinaryPresent := baseline.files["bog.wal"]
			if status.Rows != cutoff || status.OrdinaryWALRetired != !pinned || ordinaryPresent != pinned {
				t.Fatalf("first covering checkpoint: status %+v, ordinary WAL present=%t, pinned=%t", status, ordinaryPresent, pinned)
			}
			if pinned {
				requireCheckpointOK(t, view.close())
				if !s.maintain(ctx, true, false, nil, &idleObservation{}) {
					t.Fatal("maintenance stopped during predecessor retirement")
				}
				if _, err := s.root.Stat("bog.wal"); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("ordinary WAL after pin release: %v", err)
				}
			}
		})
	}
}

func remoteArchiveJourneyRows(stamp time.Time) []store.Row {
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
	return rows
}

func TestRemoteArchiveOffloadReclaimsAfterCursorDelete(t *testing.T) {
	setRemoteArchiveTestEnv(t)
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	stored, release := make(chan struct{}), make(chan struct{})
	objects := &archiveObjectServer{
		t: t, objects: make(map[string][]byte), requestedRanges: make(map[string]map[string]bool),
		holdReply: release, stored: stored,
	}
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	releasePut := sync.OnceFunc(func() { close(release) })
	defer releasePut()

	ctx, cancel := context.WithTimeout(t.Context(), 115*time.Second)
	defer cancel()
	addr, client := startupTestAddress(t)
	client.http.Timeout = 0 // Each request, including the live tail, has a context deadline.
	t.Cleanup(client.http.CloseIdleConnections)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "", "-archive-url", server.URL+"/logs/test")
	boot, finishBoot := context.WithTimeout(ctx, 5*time.Second)
	defer finishBoot()
	waitForCrashTestHealth(t, boot, client, p, addr.Port)
	_, body := client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
	finishBoot()
	assertServiceReadiness(t, body, true, "ready", "")

	request := func(method, path, input string, status int) (http.Header, []byte) {
		t.Helper()
		req, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		return client.expectResponseContext(t, req, method, path, input, status)
	}
	stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	cutoff, end := stamp.AddDate(0, 0, 1), stamp.AddDate(0, 0, 2)
	hot := store.Row{TS: cutoff, Line: "hot"}
	rows := remoteArchiveJourneyRows(stamp)
	for batch := range slices.Chunk(rows, 512) {
		_, body := request(http.MethodPost, "/ingest", string(encodePackedJourneyBatch(batch)), http.StatusNoContent)
		if len(body) != 0 {
			t.Fatalf("ingest returned a nonempty 204: %q", body)
		}
	}
	status := waitArchiveCheckpoint(t, ctx, client, uint64(len(rows)), 15*time.Second)
	// Keep the first complete du after the covering response. A concurrent
	// maintenance pass can change allocation before the stat walk finishes.
	baseline := sampleArchiveAllocation(t, ctx, dir, "first covering checkpoint", 3*time.Second, nil)
	logArchiveAllocationChanges(t, "first covering checkpoint", nil, baseline.files)
	manifest := traceArchiveCheckpoint(t, dir, "first covering checkpoint", status)
	if _, present := baseline.files["bog.wal"]; !status.OrdinaryWALRetired || present {
		t.Errorf("covering checkpoint still includes the unpinned ordinary WAL: status %+v, present=%t", status, present)
	}
	covered := localArchiveFiles(baseline, manifest.Segments)
	for _, run := range manifest.Segments {
		if covered[run.Name].blocks == 0 {
			t.Fatalf("checkpoint run %s is missing or unallocated", run.Name)
		}
	}
	if baseline.du <= 0 {
		t.Fatalf("invalid checkpoint baseline: %d bytes", baseline.du)
	}

	const limit = 1000
	filter := remoteArchiveBounds(stamp, end) + "&limit=1000"
	header, body := request(http.MethodGet, "/query?page=1&"+filter, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), rows[:limit])
	token := header.Get("Bog-Next-Cursor")
	if token == "" {
		t.Fatal("opening page did not issue a cursor")
	}
	tail := openRemoteArchiveTail(t, ctx, client)
	beforeOffload := sampleArchiveAllocation(t, ctx, dir, "before offload", 3*time.Second, nil)
	logArchiveAllocationChanges(t, "first covering checkpoint to offload", baseline.files, beforeOffload.files)
	if got := localArchiveFiles(beforeOffload, manifest.Segments); !maps.Equal(covered, got) {
		t.Errorf("covered files changed before offload: checkpoint %+v, before offload %+v", covered, got)
	}
	offloadCtx, abortOffload := context.WithTimeout(ctx, 20*time.Second)
	offload := remoteArchiveOffloadPath(cutoff)
	req, err := http.NewRequestWithContext(offloadCtx, http.MethodPost, client.base+offload, nil)
	requireCheckpointOK(t, err)
	type offloadResponse struct {
		status int
		body   []byte
		err    error
	}
	done := make(chan offloadResponse, 1)
	defer func() {
		abortOffload()
		<-done
	}()
	go func() {
		defer close(done)
		resp, err := client.http.Do(req)
		if err != nil {
			done <- offloadResponse{err: err}
			return
		}
		body, err := io.ReadAll(resp.Body)
		done <- offloadResponse{resp.StatusCode, body, errors.Join(err, resp.Body.Close())}
	}()
	select {
	case <-stored:
	case result := <-done:
		t.Fatalf("offload ended before storing an object: %+v", result)
	case <-offloadCtx.Done():
		t.Fatal("offload did not store an object")
	}
	hotIngest := time.Now()
	ingestArchiveTestRow(t, ctx, client, hot)
	hotACK := time.Now()
	tail(hot)
	t.Logf("held PUT: hot ACK after %s, SSE read after another %s", hotACK.Sub(hotIngest), time.Since(hotACK))
	held := sampleArchiveAllocation(t, ctx, dir, "held PUT", 3*time.Second, nil)
	logArchiveAllocationChanges(t, "before offload to held PUT", beforeOffload.files, held.files)
	traceArchiveCheckpoint(t, dir, "held PUT", archiveCheckStatus(t, ctx, client))
	if got := localArchiveFiles(held, manifest.Segments); !maps.Equal(covered, got) {
		t.Errorf("held PUT changed covered files: checkpoint %+v, held PUT %+v", covered, got)
	}
	releasePut()
	select {
	case result := <-done:
		requireCheckpointOK(t, result.err)
		if result.status != http.StatusOK {
			t.Fatalf("offload returned %d: %s", result.status, result.body)
		}
		checkArchiveReceipt(t, result.body, history.ArchiveReceipt{NewRows: uint64(len(rows)), ArchivedRows: uint64(len(rows))})
	case <-offloadCtx.Done():
		t.Fatal("offload did not complete after PUT reply")
	}
	objects.requireVerifiedRuns(manifest.Segments)
	afterOffload := objects.counts()
	var terminalPath string
	for offset := limit; offset < len(rows); offset += limit {
		if token == "" {
			t.Fatalf("cursor walk stopped after %d rows", offset)
		}
		path := "/query?cursor=" + url.QueryEscape(token) + "&" + filter
		header, body = request(http.MethodGet, path, "", http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(body), rows[offset:min(offset+limit, len(rows))])
		next := header.Get("Bog-Next-Cursor")
		if offset+limit < len(rows) {
			token = next
		} else if next != "" {
			t.Fatal("terminal page issued another cursor")
		} else {
			terminalPath = path
		}
	}
	pinned := sampleArchiveAllocation(t, ctx, dir, "after terminal page", 3*time.Second, nil)
	logArchiveAllocationChanges(t, "held PUT to terminal page", held.files, pinned.files)
	traceArchiveCheckpoint(t, dir, "after terminal page", archiveCheckStatus(t, ctx, client))
	if got := localArchiveFiles(pinned, manifest.Segments); !maps.Equal(covered, got) {
		t.Errorf("terminal page changed covered files: checkpoint %+v, terminal %+v", covered, got)
	}
	if 4*pinned.du < baseline.du {
		t.Errorf("pinned allocation %d bytes is below 25%% of first checkpoint baseline %d bytes", pinned.du, baseline.du)
	}
	_, body = request(http.MethodGet, terminalPath, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), rows[(len(rows)-1)/limit*limit:])
	if got := objects.counts(); got != afterOffload {
		t.Fatalf("pinned cursor accessed S3: before %+v, after %+v", afterOffload, got)
	}
	retirePath := "/query?cursor=" + url.QueryEscape(token)
	header, body = request(http.MethodDelete, retirePath, "", http.StatusNoContent)
	if len(body) != 0 || header.Get("Bog-Next-Cursor") != "" {
		t.Fatalf("cursor DELETE response: %q, %v", body, header)
	}
	retired := sampleArchiveAllocation(t, ctx, dir, "after cursor DELETE", 8*time.Second, func(sample archiveAllocationSample) bool {
		return sample.du == sample.statBytes && 4*sample.du < baseline.du &&
			len(localArchiveFiles(sample, manifest.Segments)) == 0
	})
	logArchiveAllocationChanges(t, "terminal page to cursor DELETE", pinned.files, retired.files)
	traceArchiveCheckpoint(t, dir, "after cursor DELETE", archiveCheckStatus(t, ctx, client))
	requireRetirementResponse(t, ctx, client, http.MethodDelete, retirePath, http.StatusNoContent, "")
	requireRetirementResponse(t, ctx, client, http.MethodGet, terminalPath, http.StatusGone, "query capture expired\n")
	_, body = request(http.MethodPost, offload, "", http.StatusOK)
	checkArchiveReceipt(t, body, history.ArchiveReceipt{ArchivedRows: uint64(len(rows))})
	if got := objects.counts(); got != afterOffload {
		t.Fatalf("unchanged cutoff accessed S3: before %+v, after %+v", afterOffload, got)
	}
	waitArchiveCheckpoint(t, ctx, client, uint64(len(rows)+1), 8*time.Second)
	_, body = request(http.MethodPost, remoteArchiveOffloadPath(end), "", http.StatusOK)
	checkArchiveReceipt(t, body, history.ArchiveReceipt{NewRows: 1, ArchivedRows: uint64(len(rows) + 1)})
	_, body = request(http.MethodGet, "/query?"+remoteArchiveBounds(cutoff, end), "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), []store.Row{hot})
	stopArchiveCheck(t, p)
}

func localArchiveFiles(sample archiveAllocationSample, runs []checkpoint.Segment) map[string]retirementRun {
	files := make(map[string]retirementRun)
	for _, run := range runs {
		for _, suffix := range []string{"", ".raw-index", ".projected", ".events", ".event-directory"} {
			name := run.Name + suffix
			if file, ok := sample.files[name]; ok {
				files[name] = file
			}
		}
	}
	return files
}

func traceArchiveCheckpoint(t *testing.T, dir, phase string, status checkpointStatus) *checkpoint.Manifest {
	t.Helper()
	var envelope struct {
		Payload wal.Authority `json:"payload"`
	}
	var selected string
	var manifest *checkpoint.Manifest
	for range 3 {
		wire, err := os.ReadFile(filepath.Join(dir, wal.AuthorityName))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, json.Unmarshal(wire, &envelope))
		point, err := checkpointPoint(envelope.Payload)
		requireCheckpointOK(t, err)
		selected = checkpoint.GenerationManifestName(point.Generation)
		wire, err = os.ReadFile(filepath.Join(dir, selected))
		if errors.Is(err, os.ErrNotExist) {
			continue // Authority can advance and remove the predecessor between these reads.
		}
		requireCheckpointOK(t, err)
		m, id, err := checkpoint.DecodeManifest(wire)
		requireCheckpointOK(t, err)
		if id != point.Generation || m.NextOrdinal != envelope.Payload.NextOrdinal || m.NextOrdinal < status.Rows {
			t.Fatalf("%s: checkpoint status %+v, authority %+v, manifest rows %d", phase, status, envelope.Payload, m.NextOrdinal)
		}
		manifest = m
		break
	}
	if manifest == nil {
		t.Fatalf("%s: could not read the selected manifest %s", phase, selected)
	}
	authority := envelope.Payload
	if status.Rows == manifest.NextOrdinal && (len(manifest.Segments) == 0 || manifest.Segments[0].Name != status.OldestArchiveID ||
		uint64(len(manifest.Segments)-manifest.LegacySegments) != status.ArchiveCount) {
		t.Fatalf("%s: selected %s disagrees with checkpoint status %+v", phase, selected, status)
	}
	t.Logf("%s: /checkpointz %+v, selected manifest %s rows=%d, durable rows=%d, active WAL %s",
		phase, status, selected, authority.NextOrdinal, authority.CommittedOrdinal, authority.Tail)
	return manifest
}

type archiveAllocationSample struct {
	du, statBytes int64
	files         map[string]retirementRun
}

func sampleArchiveAllocation(t *testing.T, ctx context.Context, dir, phase string, timeout time.Duration,
	accept func(archiveAllocationSample) bool,
) archiveAllocationSample {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	started := time.Now()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		allocated, duErr := archiveAllocatedBytes(ctx, dir)
		files, statBytes, vanished, err := readArchiveFileAllocations(dir)
		requireCheckpointOK(t, err)
		sample := archiveAllocationSample{du: allocated, statBytes: statBytes, files: files}
		if duErr == nil && (accept == nil || accept(sample)) {
			t.Logf("%s after %s: du %d bytes, stat %d bytes, vanished during walk %v",
				phase, time.Since(started), allocated, statBytes, vanished)
			return sample
		}
		if accept == nil {
			t.Logf("%s: incomplete du sample: %v (stat %d bytes, vanished during walk %v)", phase, duErr, statBytes, vanished)
		}
		select {
		case <-ctx.Done():
			logArchiveAllocationChanges(t, phase+" (last sample)", nil, files)
			t.Fatalf("%s after %s: du %d bytes (%v), stat %d bytes, vanished during walk %v",
				phase, time.Since(started), allocated, duErr, statBytes, vanished)
		case <-ticker.C:
		}
	}
}

func readArchiveFileAllocations(dir string) (map[string]retirementRun, int64, []string, error) {
	files := make(map[string]retirementRun)
	type fileID struct{ device, inode uint64 }
	seen := make(map[fileID]struct{})
	var total int64
	var vanished []string
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		name, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			return relErr
		}
		var info fs.FileInfo
		if err == nil {
			info, err = entry.Info()
		}
		if errors.Is(err, fs.ErrNotExist) && name != "." {
			vanished = append(vanished, name)
			return nil
		}
		if err != nil {
			return err
		}
		stat := info.Sys().(*syscall.Stat_t)
		file := retirementRun{device: uint64(stat.Dev), inode: stat.Ino, blocks: stat.Blocks}
		files[name] = file
		id := fileID{file.device, file.inode}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			total += file.blocks * 512
		}
		return nil
	})
	return files, total, vanished, err
}

func TestArchiveFileAllocationsWithStagingLink(t *testing.T) {
	dir := t.TempDir()
	stage := filepath.Join(dir, "stage")
	requireCheckpointOK(t, os.Mkdir(stage, 0700))
	staged, selected := filepath.Join(stage, "run"), filepath.Join(dir, "run")
	requireCheckpointOK(t, os.WriteFile(staged, make([]byte, 4096), 0600))
	requireCheckpointOK(t, os.Link(staged, selected))
	stagedName := filepath.Join("stage", "run")
	for _, wantLink := range []bool{true, false} {
		files, total, vanished, err := readArchiveFileAllocations(dir)
		requireCheckpointOK(t, err)
		du, err := archiveAllocatedBytes(t.Context(), dir)
		requireCheckpointOK(t, err)
		link, present := files[stagedName]
		run := files["run"]
		if total != du || len(vanished) != 0 || run.blocks == 0 || present != wantLink || (present && link != run) {
			t.Fatalf("staging link expected %t: du %d, stat %d, vanished %v, files %v", wantLink, du, total, vanished, files)
		}
		if wantLink {
			requireCheckpointOK(t, os.Remove(staged))
		}
	}
}

func logArchiveAllocationChanges(t *testing.T, phase string, before, after map[string]retirementRun) {
	t.Helper()
	for _, name := range slices.Sorted(maps.Keys(before)) {
		if _, ok := after[name]; !ok {
			t.Logf("%s: removed %s %+v", phase, name, before[name])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(after)) {
		file := after[name]
		if old, ok := before[name]; !ok {
			t.Logf("%s: added %s %+v", phase, name, file)
		} else if old != file {
			t.Logf("%s: changed %s from %+v to %+v", phase, name, old, file)
		}
	}
}

func waitArchiveAllocation(t *testing.T, ctx context.Context, dir, phase string, timeout time.Duration, accept func(int64) bool) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	started := time.Now()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		allocated, duErr := archiveAllocatedBytes(ctx, dir)
		total, classes, err := archiveAllocationBreakdown(dir)
		// Maintenance may move files between du and stat. Keep polling until
		// both see the same allocation and the phase threshold is satisfied.
		if duErr == nil && err == nil && allocated == total && accept(total) {
			t.Logf("%s after %s: du %d bytes, allocation by file class %v", phase, time.Since(started), allocated, classes)
			return total
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: du %d (%v), breakdown %d %v (%v), deadline %s", phase, allocated, duErr, total, classes, err, timeout)
		case <-ticker.C:
		}
	}
}

func setRemoteArchiveTestEnv(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("BOG_CAPACITY_CONTROL", "")
}

type archiveObjectCounts struct{ count, puts, reads int }

func (s *archiveObjectServer) counts() archiveObjectCounts {
	s.mu.Lock()
	defer s.mu.Unlock()
	return archiveObjectCounts{len(s.objects), s.putCount, s.getCount}
}

func (s *archiveObjectServer) requireVerifiedRuns(runs []checkpoint.Segment) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.objects) != len(runs) {
		s.t.Fatalf("offload stored %d objects, want %d runs", len(s.objects), len(runs))
	}
	var ranges, verifiedBytes int64
	for _, run := range runs {
		path := "/logs/test/" + run.SHA256
		if size := len(s.objects[path]); int64(size) != run.Size {
			s.t.Fatalf("object for %s has %d bytes, want %d", run.Name, size, run.Size)
		}
		for first := int64(0); first < run.Size; first += history.ArchiveRangeSize {
			limit := min(first+history.ArchiveRangeSize, run.Size)
			interval := fmt.Sprintf("bytes=%d-%d", first, limit-1)
			if !s.requestedRanges[path][interval] {
				s.t.Fatalf("receipt for %s omitted range verification %s", run.Name, interval)
			}
			ranges++
			verifiedBytes += limit - first
		}
	}
	s.t.Logf("offload verified %d ranges covering %d bytes in %d immutable objects", ranges, verifiedBytes, len(runs))
}

func remoteArchiveBounds(start, end time.Time) string {
	return url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}}.Encode()
}

func remoteArchiveOffloadPath(cutoff time.Time) string {
	return "/archive/offload?before=" + url.QueryEscape(cutoff.Format(time.RFC3339Nano))
}

func ingestArchiveTestRow(t *testing.T, ctx context.Context, client serviceClient, row store.Row) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, body := client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", volumePayload(t, row), http.StatusNoContent)
	if len(body) != 0 {
		t.Fatalf("ingest %q returned a nonempty 204: %q", row.Line, body)
	}
}

func waitArchiveCheckpoint(t *testing.T, ctx context.Context, client serviceClient, rows uint64, timeout time.Duration) checkpointStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var status checkpointStatus
	waitPackedCondition(t, ctx, func() bool {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		status = decodeCheckpointStatus(t, header, body)
		return status.Rows == rows && status.OldestArchiveID != ""
	})
	return status
}

func checkArchiveReceipt(t *testing.T, body []byte, want history.ArchiveReceipt) {
	t.Helper()
	var got map[string]*uint64
	requireCheckpointOK(t, json.Unmarshal(body, &got))
	newRows, archivedRows := got["new_rows"], got["archived_rows"]
	if newRows == nil || archivedRows == nil || *newRows != want.NewRows || *archivedRows != want.ArchivedRows {
		t.Fatalf("offload receipt = %s, want %+v", body, want)
	}
}

func TestRemoteArchiveInterruptedPutProcessRecovery(t *testing.T) {
	setRemoteArchiveTestEnv(t)

	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	stored, release := make(chan struct{}), make(chan struct{})
	objects := &archiveObjectServer{t: t, objects: make(map[string][]byte), holdReply: release, stored: stored}
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	defer close(release)
	setFailures := func(putStatus, readStatus int, corrupt bool) {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		objects.putStatus, objects.readStatus, objects.corrupt = putStatus, readStatus, corrupt
	}
	stats := objects.counts

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	addr, client := startupTestAddress(t)
	client.http.Timeout = 12 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func() *child {
		t.Helper()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "",
			"-archive-url", server.URL+"/logs/test", "-ocsf=true")
		boot, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		waitForCrashTestHealth(t, boot, client, p, addr.Port)
		_, body := client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
		assertServiceReadiness(t, body, true, "ready", "")
		return p
	}
	request := func(method, path string, status int) (http.Header, []byte) {
		t.Helper()
		timeout := 3 * time.Second
		if method == http.MethodPost {
			timeout = 12 * time.Second
		}
		reqCtx, stop := context.WithTimeout(ctx, timeout)
		defer stop()
		return client.expectResponseContext(t, reqCtx, method, path, "", status)
	}
	ingest := func(row store.Row) {
		t.Helper()
		ingestArchiveTestRow(t, ctx, client, row)
	}
	stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	cutoff, end := stamp.AddDate(0, 0, 1), stamp.AddDate(0, 0, 2)
	cold := store.Row{TS: stamp, Line: "Jan 2 00:00:00 edge sshd[42]: Accepted password for arch84 from 192.0.2.8 port 2222 ssh2"}
	hot := store.Row{TS: cutoff, Line: "hot"}
	hot2 := store.Row{TS: cutoff.Add(time.Second), Line: "hot2"}
	bounds := remoteArchiveBounds
	all := bounds(stamp, end)
	raw, events := "/query?page=1&"+all, "/events?class_uid=3002&"+all
	offload := remoteArchiveOffloadPath(cutoff)
	requireReceipt := func(path string, want history.ArchiveReceipt) {
		t.Helper()
		_, body := request(http.MethodPost, path, http.StatusOK)
		checkArchiveReceipt(t, body, want)
	}
	requireRaw := func(path string, want ...store.Row) {
		t.Helper()
		_, body := request(http.MethodGet, path, http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(body), want)
	}
	requireUnavailable := func(method, path string) {
		t.Helper()
		header, body := request(method, path, http.StatusServiceUnavailable)
		if string(body) != "archive unavailable\n" || header.Get("Bog-Next-Cursor") != "" {
			t.Fatalf("%s %s returned %q with headers %v", method, path, body, header)
		}
	}

	p := start()
	ingest(cold)
	checkpoint := waitArchiveCheckpoint(t, ctx, client, 1, 8*time.Second)
	local := filepath.Join(dir, checkpoint.OldestArchiveID)
	localInfo, err := os.Stat(local)
	requireCheckpointOK(t, err)
	tail := openRemoteArchiveTail(t, ctx, client)

	// The object store retains the bytes, but Bog cannot complete coverage
	// verification or publish placement while the initial PUT is held.
	offloadCtx, abortOffload := context.WithCancel(ctx)
	defer abortOffload()
	req, err := http.NewRequestWithContext(offloadCtx, http.MethodPost, client.base+offload, nil)
	requireCheckpointOK(t, err)
	done := make(chan struct{})
	var offloadErr error
	var offloadStatus string
	go func() {
		defer close(done)
		resp, err := client.http.Do(req)
		offloadErr = err
		if err == nil {
			offloadStatus = resp.Status
			offloadErr = resp.Body.Close()
		}
	}()
	defer func() {
		abortOffload()
		<-done
	}()
	select {
	case <-stored:
	case <-done:
		t.Fatalf("offload ended before the object was stored: %q %v", offloadStatus, offloadErr)
	case <-time.After(3 * time.Second):
		t.Fatalf("object was not stored: %s", p.logs.String())
	}
	if got := stats(); got != (archiveObjectCounts{count: 1, puts: 1}) {
		t.Fatalf("S3 before crash = %+v, want one stored PUT and no coverage reads", got)
	}
	ingest(hot)
	tail(hot)
	select {
	case <-done:
		t.Fatalf("offload ended before SIGKILL: %q %v", offloadStatus, offloadErr)
	default:
	}
	killArchiveChild(t, p)
	select {
	case <-done:
		if offloadStatus != "" || offloadErr == nil || offloadCtx.Err() != nil {
			t.Fatalf("interrupted offload: status %q, error %v, context %v", offloadStatus, offloadErr, offloadCtx.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interrupted offload client did not return after SIGKILL")
	}

	setFailures(http.StatusServiceUnavailable, http.StatusServiceUnavailable, false)
	p = start()
	requireRaw(raw, cold, hot)
	if got := stats(); got != (archiveObjectCounts{count: 1, puts: 1}) {
		t.Fatalf("local recovery accessed S3: %+v", got)
	}
	requireUnavailable(http.MethodPost, offload)
	requireRaw(raw, cold, hot)

	// The interrupted upload still owns the immutable object key. Until the
	// stored bytes verify, its local run must remain the selected placement.
	beforeCorruption := stats()
	setFailures(0, 0, true)
	requireUnavailable(http.MethodPost, offload)
	afterCorruption := stats()
	if afterCorruption.count != 1 || afterCorruption.puts <= beforeCorruption.puts || afterCorruption.reads <= beforeCorruption.reads {
		t.Fatalf("retry did not verify the corrupt stored object: before %+v, after %+v", beforeCorruption, afterCorruption)
	}
	requireRaw(raw, cold, hot)
	if got := stats(); got != afterCorruption {
		t.Fatalf("failed verification changed the selected placement: before local query %+v, after %+v", afterCorruption, got)
	}

	setFailures(0, 0, false)
	header, body := request(http.MethodGet, "/query?page=1&limit=1&"+all, http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), []store.Row{cold})
	token := header.Get("Bog-Next-Cursor")
	if token == "" {
		t.Fatal("first page did not issue a cursor")
	}
	requireReceipt(offload, history.ArchiveReceipt{NewRows: 1, ArchivedRows: 1})
	afterRetry := stats()
	if afterRetry.count != 1 || afterRetry.puts <= afterCorruption.puts || afterRetry.reads <= afterCorruption.reads {
		t.Fatalf("retry did not verify the original immutable object: before %+v, after %+v", afterCorruption, afterRetry)
	}
	requireReceipt(offload, history.ArchiveReceipt{ArchivedRows: 1})
	if got := stats(); got != afterRetry {
		t.Fatalf("repeated cutoff accessed S3: before %+v, after %+v", afterRetry, got)
	}

	cursor := "cursor=" + url.QueryEscape(token)
	requireRaw("/query?"+cursor+"&limit=1&"+all, hot)
	info, err := os.Stat(local)
	requireCheckpointOK(t, err)
	if !os.SameFile(localInfo, info) {
		t.Fatalf("cursor did not retain the original inode at %s", local)
	}
	setFailures(0, http.StatusNotFound, false)
	// A new capture selects the remote placement even while the old cursor
	// retains its local copy. The outage cannot expose stale local fallback.
	requireUnavailable(http.MethodGet, raw)
	tail = openRemoteArchiveTail(t, ctx, client)
	ingest(hot2)
	tail(hot2)
	info, err = os.Stat(local)
	requireCheckpointOK(t, err)
	if !os.SameFile(localInfo, info) {
		t.Fatalf("original inode at %s changed before crash", local)
	}
	// Restart must recover durable placement and reclaim the local copy
	// whose cursor pin was abandoned by the killed process.
	killArchiveChild(t, p)
	beforeRestart := stats()
	p = start()
	if got := stats(); got != beforeRestart {
		t.Fatalf("startup with remote placement accessed S3: before %+v, after %+v", beforeRestart, got)
	}
	waitForArchiveReclaim(t, ctx, local)
	for _, fault := range []struct {
		status  int
		corrupt bool
	}{
		{status: http.StatusServiceUnavailable},
		{status: http.StatusNotFound},
		{corrupt: true},
	} {
		setFailures(0, fault.status, fault.corrupt)
		for _, path := range []string{raw, events} {
			beforeQuery := stats()
			requireUnavailable(http.MethodGet, path)
			if got := stats(); got.reads <= beforeQuery.reads {
				t.Fatalf("%s did not read an archive range with fault %+v: before %+v, after %+v", path, fault, beforeQuery, got)
			}
		}
		beforeHotQuery := stats()
		requireRaw("/query?"+bounds(cutoff, hot2.TS), hot)
		if got := stats(); got != beforeHotQuery {
			t.Fatalf("hot-only query accessed S3 during fault %+v: before %+v, after %+v", fault, beforeHotQuery, got)
		}
	}
	setFailures(0, 0, false)
	requireRaw(raw, cold, hot, hot2)
	_, body = request(http.MethodGet, events, http.StatusOK)
	requireEventRows(t, bytes.NewReader(body), cold)
	stopArchiveCheck(t, p)
}

func killArchiveChild(t *testing.T, p *child) {
	t.Helper()
	err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("expected SIGKILL exit: %v\n%s", err, p.logs.String())
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL exit: %v\n%s", exit, p.logs.String())
	}
}

func openRemoteArchiveTail(t *testing.T, ctx context.Context, client serviceClient) func(store.Row) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	ready := time.AfterFunc(time.Second, cancel)
	defer ready.Stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/tail", nil)
	requireCheckpointOK(t, err)
	resp, err := client.http.Do(req)
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		cancel()
		requireCheckpointOK(t, resp.Body.Close())
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("tail response: %s %v", resp.Status, resp.Header)
	}
	reader := bufio.NewReader(resp.Body)
	for _, want := range []string{"event: ready\n", "\n"} {
		line, err := reader.ReadString('\n')
		if err != nil || line != want {
			t.Fatalf("tail readiness = %q, %v, want %q", line, err, want)
		}
	}
	if !ready.Stop() {
		t.Fatal("tail readiness exceeded one second")
	}
	return func(want store.Row) {
		t.Helper()
		defer cancel()
		deadline := time.AfterFunc(time.Second, cancel)
		defer deadline.Stop()
		got, err := readLiveReplayRow(reader)
		if err != nil || got != want || !deadline.Stop() {
			t.Fatalf("tail row within one second of ACK = %+v, %v, want %+v", got, err, want)
		}
	}
}

func waitForArchiveReclaim(t *testing.T, ctx context.Context, path string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		requireCheckpointOK(t, err)
		select {
		case <-ctx.Done():
			t.Fatalf("maintenance did not reclaim %s after cursor release", path)
		case <-ticker.C:
		}
	}
}
