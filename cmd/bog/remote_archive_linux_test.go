package main

import (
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
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

type archiveObjectServer struct {
	t                  *testing.T
	mu                 sync.Mutex
	objects            map[string][]byte
	putCount, getCount int
	readStatus         int
	corrupt            bool
	holdReply          chan struct{}
	stored             chan struct{}
}

func (s *archiveObjectServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(b)))
		w.Header().Set("Content-Length", strconv.Itoa(last-first+1))
		w.WriteHeader(http.StatusPartialContent)
		body := b[first : last+1]
		if corrupt {
			body = bytes.Clone(body)
			body[0] ^= 1
		}
		if _, err := w.Write(body); err != nil && r.Context().Err() == nil {
			s.t.Errorf("write S3 range: %v", err)
		}
	default:
		s.t.Errorf("unexpected object store method %q", r.Method)
		w.WriteHeader(http.StatusMethodNotAllowed)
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
	write(s, []store.Row{cold})
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
	wire, _, err := s.readManifest(s.manifest)
	requireCheckpointOK(t, err)
	manifest, _, err := checkpoint.DecodeManifest(wire)
	requireCheckpointOK(t, err)
	local := filepath.Join(dir, manifest.Segments[0].Name)

	offload := "/archive/offload?before=" + url.QueryEscape(hot.Format(time.RFC3339Nano))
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
		{http.MethodPost, "/archive/offload?before=" + url.QueryEscape(start.Format(time.RFC3339Nano)), http.StatusOK},
	} {
		if got := eventRequest(t, handler, req.method, req.path); got.Code != req.status {
			t.Fatalf("%s %s = %d %q", req.method, req.path, got.Code, got.Body)
		}
	}
	checkReceipt := func(handler http.Handler, path string, want history.ArchiveReceipt) {
		t.Helper()
		response := eventRequest(t, handler, http.MethodPost, path)
		var receipt history.ArchiveReceipt
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &receipt) != nil || receipt != want {
			t.Fatalf("offload = %d %q, want %+v", response.Code, response.Body, want)
		}
	}

	// Cancel after S3 persisted the PUT but before Bog can acknowledge or
	// publish placement. Restart must use the sealed local bytes.
	reqCtx, abort := context.WithCancel(ctx)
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
	write(s, []store.Row{warm})
	abort()
	select {
	case <-done:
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
	objects.readStatus = 0
	objects.mu.Unlock()
	first := eventRequest(t, handler, http.MethodGet, "/query?page=1&limit=1&"+bounds)
	token := first.Header().Get("Bog-Next-Cursor")
	if first.Code != http.StatusOK || token == "" {
		t.Fatalf("opening page = %d %q", first.Code, first.Body)
	}
	checkReceipt(handler, offload, history.ArchiveReceipt{NewRows: 1, ArchivedRows: 1})
	checkReceipt(handler, offload, history.ArchiveReceipt{ArchivedRows: 1})
	requireCheckpointOK(t, s.reclaim(ctx))
	if _, err := os.Stat(local); err != nil {
		t.Fatalf("held local copy: %v", err)
	}
	next := eventRequest(t, handler, http.MethodGet, "/query?cursor="+url.QueryEscape(token)+"&limit=1&"+bounds)
	if next.Code != http.StatusOK {
		t.Fatalf("continuation = %d %q", next.Code, next.Body)
	}
	requireRawEventRows(t, next.Body, []store.Row{warm})
	del := eventRequest(t, handler, http.MethodDelete, "/query?cursor="+url.QueryEscape(token))
	if del.Code != http.StatusNoContent || del.Body.Len() != 0 {
		t.Fatalf("release = %d %q", del.Code, del.Body)
	}
	requireCheckpointOK(t, s.reclaim(ctx))
	if _, err := os.Stat(local); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reclaimed copy stat = %v", err)
	}
	// Interrupt publication before selecting a new checkpoint. Pending
	// cleanup and the next checkpoint both work through an S3 outage.
	view, err := s.pin(ctx)
	requireCheckpointOK(t, err)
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
	requireCheckpointOK(t, view.close())

	objects.mu.Lock()
	objects.readStatus = http.StatusServiceUnavailable
	readsBeforeCleanup := objects.getCount
	objects.mu.Unlock()
	requireCheckpointOK(t, s.finishPublicationCleanup(ctx))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 2}))
	objects.mu.Lock()
	readsAfterCleanup := objects.getCount
	objects.readStatus = 0
	objects.mu.Unlock()
	if readsAfterCleanup != readsBeforeCleanup {
		t.Fatalf("checkpoint recovery and advancement fetched %d object ranges", readsAfterCleanup-readsBeforeCleanup)
	}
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
	if initialReads != startupReads || puts != 3 {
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
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(2 + len(rows))}))
	checkReceipt(handler, "/archive/offload?before="+url.QueryEscape(hot.Add(time.Hour).Format(time.RFC3339Nano)),
		history.ArchiveReceipt{NewRows: uint64(1 + len(rows)), ArchivedRows: uint64(2 + len(rows))})
	packedBounds := query(rows[311].TS, rows[312].TS)
	requireRawEventRows(t, eventRequest(t, handler, http.MethodGet, "/query?"+packedBounds).Body, rows[311:312])
	requireEvents(t, eventRequest(t, handler, http.MethodGet, "/events?class_uid=3002&user.name=packedarchive&"+packedBounds), rows[311:312]...)
}
