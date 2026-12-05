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
	"strings"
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
	gets  atomic.Int64
	bytes atomic.Int64
	hold  atomic.Pointer[searchRangeHold]
}

type searchRangeResponse struct {
	http.ResponseWriter
	bytes *atomic.Int64
}

func (w searchRangeResponse) Write(body []byte) (int, error) {
	n, err := w.ResponseWriter.Write(body)
	w.bytes.Add(int64(n))
	return n, err
}

func (s *searchObjectServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.gets.Add(1)
		w = searchRangeResponse{w, &s.bytes}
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

type searchTransfer struct {
	gets, bytes int64
}

func (s *searchObjectServer) takeTransfer() searchTransfer {
	return searchTransfer{s.gets.Swap(0), s.bytes.Swap(0)}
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
	var hashes [5]string
	var classOnly []store.Row
	for i := range rows {
		line := fmt.Sprintf("edge worker completed replica transfer to datanode %d lane 17", i%32)
		if variant := i % 32; variant < len(hashes) {
			hash := fmt.Sprintf("%x", sha256.Sum256([]byte(strconv.Itoa(i))))
			if i >= witness && i < witness+len(hashes) {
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
			case 4:
				line = fmt.Sprintf(`192.0.2.8 - - [02/Jan/2006:15:04:05 -0700] "GET /api/%s%%2Fitem?keep=1 HTTP/1.1" 207 33`, hash)
			}
		}
		if i == witness+len(hashes) {
			line = "local-login user=archive-operator"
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
		"class_uid=3002&status_id=1&src_endpoint.ip=192.0.2.8&user.name=u" + hashes[0],
		"class_uid=3002&status_id=2&src_endpoint.ip=192.0.2.8&user.name=u" + hashes[1],
		"class_uid=1007&actor.user.uid=1000&status_id=1&process.cmd_line=" + url.QueryEscape("stat /srv/"+hashes[2]),
		fmt.Sprintf("class_uid=3001&activity_id=1&actor.user.uid=0&user.uid=%d&user.name=u%s", witness+3+1000, hashes[3]),
		"class_uid=4002&http_response.code=207&src_endpoint.ip=192.0.2.8&http_request.url.path=" +
			url.QueryEscape("/api/"+hashes[4]+"%2Fitem"),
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
	objects.takeTransfer()
	s, handler, shut = open()
	defer shut()
	if startup := objects.takeTransfer(); startup != (searchTransfer{}) {
		t.Fatalf("restart made %d S3 GETs and received %d body bytes", startup.gets, startup.bytes)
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
	requireSelective := func(label string, hit bool) {
		t.Helper()
		transfer := objects.takeTransfer()
		if (hit && (transfer.gets == 0 || transfer.bytes == 0)) || transfer.bytes >= storedBytes/2 {
			t.Fatalf("%s made %d GETs and received %d B of %d B", label, transfer.gets, transfer.bytes, storedBytes)
		}
		t.Logf("%s made %d GETs and received %d B of %d B", label, transfer.gets, transfer.bytes, storedBytes)
	}
	requireNoTransfer := func(label string) {
		t.Helper()
		if transfer := objects.takeTransfer(); transfer != (searchTransfer{}) {
			t.Fatalf("%s made %d GETs and received %d B", label, transfer.gets, transfer.bytes)
		}
	}
	query(raw(infix), rows[witness])
	requireSelective("selective raw", true)
	query(raw("!bog84miss!" + infix))
	requireSelective("raw miss", false)
	query("/query?" + bounds(end, end.Add(time.Hour)))
	requireNoTransfer("outside archived time")
	query("/query?"+bounds(rows[witness].TS.Add(-3*time.Millisecond), rows[witness].TS.Add(3*time.Millisecond)), rows[witness-6:witness+6]...)
	objects.takeTransfer()
	for i, filter := range filters {
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filter)), rows[witness+i])
		requireSelective(filter, true)
	}
	for _, filter := range []string{
		"class_uid=3002&src_endpoint.ip=192.0.2.8&status_id=1&user.name=absent-bog84-user",
		"class_uid=3001&activity_id=1&actor.user.uid=0&user.uid=absent-bog84-uid",
	} {
		requireEvents(t, eventRequest(t, handler, http.MethodGet, events(filter)))
		requireSelective(filter, false)
	}
	// The accepted login and the failed login share a group and timestamp.
	// Their fields cannot jointly satisfy a filter on one event.
	crossRow := "class_uid=3002&src_endpoint.ip=192.0.2.8&status_id=2&user.name=u" + hashes[0]
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events(crossRow)))
	objects.takeTransfer()
	requireEvents(t, eventRequest(t, handler, http.MethodGet, events("class_uid=3002&limit=128")), classOnly...)
	objects.takeTransfer()

	for i, path := range []string{raw(infix), events(filters[1])} {
		func() {
			hold := &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
			objects.hold.Store(hold)
			release := sync.OnceFunc(func() { close(hold.release) })
			reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			done := make(chan *httptest.ResponseRecorder, 1)
			var request sync.WaitGroup
			request.Go(func() {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(reqCtx, http.MethodGet, path, nil))
				done <- w
			})
			defer func() {
				cancel()
				release()
				request.Wait()
			}()
			select {
			case <-hold.started:
			case <-reqCtx.Done():
				t.Fatalf("%s did not start a remote range", path)
			}
			row := store.Row{TS: end.Add(time.Duration(i) * time.Second), Line: "hot during archived range read"}
			if i == 1 {
				row = rows[witness+1]
				row.Line = strings.Replace(row.Line, " edge ", " hot-edge ", 1)
			}
			w := httptest.NewRecorder()
			started := time.Now()
			handler.ServeHTTP(w, httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/ingest",
				bytes.NewReader(encodePackedJourneyBatch([]store.Row{row}))))
			if w.Code != http.StatusNoContent || w.Body.Len() != 0 || reqCtx.Err() != nil {
				t.Fatalf("ingest with held archive range = %d %s (%v)", w.Code, w.Body, reqCtx.Err())
			}
			t.Logf("durable 204 during held range for %s in %s", path, time.Since(started))
			release()
			select {
			case w := <-done:
				if i == 0 {
					if w.Code != http.StatusOK {
						t.Fatalf("released raw query = %d %s", w.Code, w.Body)
					}
					requireRawEventRows(t, w.Body, rows[witness:witness+1])
				} else {
					requireEvents(t, w, rows[witness+1])
				}
			case <-reqCtx.Done():
				t.Fatalf("released query failed to finish: %v", reqCtx.Err())
			}
			requireSelective("released query "+path, true)
			if i == 1 {
				requireEvents(t, eventRequest(t, handler, http.MethodGet, path), rows[witness+1], row)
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
	}, SourceIP: "192.0.2.8"}}
	objects.takeTransfer()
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
	requireSelective("projected-only conjunction", true)

	objects.takeTransfer()
	work = store.NewQueryWork(ctx, defaultRetainedQueryWork)
	capture, err = source.OpenEvents(ctx, req, work)
	requireCheckpointOK(t, err)
	var exhaustive []store.Row
	err = capture.Scan(ctx, req, work, func(row httpapi.EventRow) error {
		if !req.Filter.Matches(row.Event) {
			return fmt.Errorf("unbounded scan returned unexpected event %+v", row.Event)
		}
		exhaustive = append(exhaustive, row.Raw)
		return nil
	})
	requireCheckpointOK(t, errors.Join(err, capture.Close()))
	if !slices.Equal(exhaustive, []store.Row{earlier, rows[witness], rows[witness]}) {
		t.Fatalf("unbounded originals = %v", exhaustive)
	}
	requireSelective("unbounded conjunction", true)

	shut()
	projector, err := ingest.CompileEventMappings([]byte(`{"mappings":[{
		"class_uid":3002,"pattern":"^local-login user=(?P<user>[^ ]+)$",
		"fields":{"user.name":"${user}","status_id":1}
	}]}`))
	requireCheckpointOK(t, err)
	cfg.eventProjector = projector
	_, handler, shut = open()
	defer shut()
	requireNoTransfer("restart with new mapping")
	mappedRow := rows[witness+len(hashes)]
	mappedPath := "/events?class_uid=3002&status_id=1&user.name=archive-operator&" +
		bounds(mappedRow.TS, mappedRow.TS.Add(time.Nanosecond))
	mapped := eventRequest(t, handler, http.MethodGet, mappedPath)
	var mappedWire struct {
		TS    time.Time
		Line  string
		Event struct {
			Class  int `json:"class_uid"`
			Status int `json:"status_id"`
			User   struct{ Name string }
		}
	}
	if mapped.Code != http.StatusOK || json.Unmarshal(mapped.Body.Bytes(), &mappedWire) != nil ||
		!mappedWire.TS.Equal(mappedRow.TS) || mappedWire.Line != mappedRow.Line ||
		mappedWire.Event.Class != 3002 || mappedWire.Event.Status != 1 || mappedWire.Event.User.Name != "archive-operator" {
		t.Fatalf("event under a new mapping = %d %s", mapped.Code, mapped.Body)
	}
	requireSelective("new mapping fallback", true)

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
}
