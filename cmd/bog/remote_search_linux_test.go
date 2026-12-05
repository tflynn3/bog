package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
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
	bytes atomic.Int64
	hold  atomic.Pointer[searchRangeHold]
}

func (s *searchObjectServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		var first, last int64
		if n, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &first, &last); n == 2 && err == nil {
			s.bytes.Add(last - first + 1)
		}
		if hold := s.hold.Swap(nil); hold != nil {
			close(hold.started)
			select {
			case <-hold.release:
			case <-r.Context().Done():
				return
			}
		}
	}
	s.archiveObjectServer.ServeHTTP(w, r)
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
				line = fmt.Sprintf("type=USER_CMD cmd=\"stat /srv/%s\" auid=1000 addr=192.0.2.8 res=success", hash)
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
	for batch := range slices.Chunk(rows, 256) {
		write(batch...)
	}
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: count}))
	filters := []string{
		"class_uid=3002&status_id=1&user.name=u" + hashes[0],
		"class_uid=3002&status_id=2&user.name=u" + hashes[1],
		"class_uid=1007&actor.user.uid=1000&process.cmd_line=" + url.QueryEscape("stat /srv/"+hashes[2]),
		fmt.Sprintf("class_uid=3001&activity_id=1&user.uid=%d&user.name=u%s", witness+3+1000, hashes[3]),
	}
	for i, filter := range filters {
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filter)), rows[witness+i])
	}
	got := eventRequest(t, handler, http.MethodPost, "/archive/offload?before="+url.QueryEscape(end.Format(time.RFC3339Nano)))
	var receipt history.ArchiveReceipt
	if got.Code != http.StatusOK || json.Unmarshal(got.Body.Bytes(), &receipt) != nil ||
		receipt != (history.ArchiveReceipt{NewRows: count, ArchivedRows: count}) {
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
	objects.bytes.Store(0)
	s, handler, shut = open()
	defer shut()
	if startup := objects.bytes.Load(); startup != 0 {
		t.Fatalf("restart requested %d S3 bytes", startup)
	}
	objects.mu.Lock()
	objects.readStatus = 0
	objects.mu.Unlock()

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
	rawBytes := objects.bytes.Swap(0)
	if rawBytes == 0 || rawBytes >= storedBytes/2 {
		t.Fatalf("selective raw requested %d B of %d B", rawBytes, storedBytes)
	}
	query(raw("!bog84miss!" + infix))
	if received := objects.bytes.Swap(0); received != 0 {
		t.Fatalf("raw miss requested %d B", received)
	}
	query("/query?"+bounds(rows[witness].TS.Add(-3*time.Millisecond), rows[witness].TS.Add(3*time.Millisecond)), rows[witness-6:witness+6]...)
	for i, filter := range filters {
		objects.bytes.Store(0)
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filter)), rows[witness+i])
		if received := objects.bytes.Load(); i < 3 && (received == 0 || received >= storedBytes/2) {
			t.Fatalf("exact event filter %q requested %d B of %d B", filter, received, storedBytes)
		}
	}
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events("class_uid=3002&user.name=absent-bog84-user")))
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
