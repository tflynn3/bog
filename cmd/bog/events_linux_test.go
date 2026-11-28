package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

const eventURL = "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:05:00Z&class_uid=4002&http_request.url.path=/target&limit=10"

var eventEpoch = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func eventTestRow(i int, path string) store.Row {
	ts := eventEpoch.Add(time.Duration(i) * time.Second)
	method, status := "GET", 200
	if i%2 != 0 {
		method, status = "POST", 404
	}
	line := fmt.Sprintf(`192.0.2.%d - - [%s] "%s %s HTTP/1.1" %d %d`,
		1+i%200, ts.Format("02/Jan/2006:15:04:05 -0700"), method, path, status, 100+i)
	return store.Row{TS: ts, Line: line}
}

func eventRequest(t *testing.T, h http.Handler, method, path string, rows ...store.Row) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, &body))
	return w
}

func eventServer(t *testing.T, dir string, work uint64) (*retained, http.Handler) {
	t.Helper()
	s, err := openRetained(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	probe, err := s.root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	h, api := newReadyHandler(ctx, config{maxResponseBytes: 32 << 20, queryConcurrency: 2, queryWorkBudget: work}, s, probe, false)
	t.Cleanup(func() {
		cancel()
		ctx, cancelClose := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelClose()
		if err := errors.Join(api.Close(ctx), probe.Close()); err != nil {
			t.Error(err)
		}
	})
	return s, h
}

func requireEvents(t *testing.T, w *httptest.ResponseRecorder, want ...store.Row) {
	t.Helper()
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/x-ndjson" ||
		w.Header().Get("Bog-Next-Cursor") != "" {
		t.Fatalf("events = %d %v %q", w.Code, w.Header(), w.Body)
	}
	dec := json.NewDecoder(w.Body)
	for i, row := range want {
		var got struct {
			TS    time.Time
			Line  string
			Event struct {
				ClassUID int `json:"class_uid"`
				Source   struct {
					IP string
				} `json:"src_endpoint"`
				Request struct {
					Method string `json:"http_method"`
					URL    struct{ Path string }
				} `json:"http_request"`
				Response struct{ Code int } `json:"http_response"`
			}
		}
		if err := dec.Decode(&got); err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		e, ok := ingest.MapEvent(row.Line)
		if !ok || !got.TS.Equal(row.TS) || got.Line != row.Line || got.Event.ClassUID != e.ClassUID ||
			got.Event.Source.IP != e.SourceIP || got.Event.Request.Method != e.Method ||
			got.Event.Request.URL.Path != e.Path || got.Event.Response.Code != e.Code {
			t.Fatalf("row %d = %+v for %+v", i, got, row)
		}
	}
	if dec.More() {
		t.Fatal("unexpected additional records")
	}
}

func TestSelectiveEventsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	want := []store.Row{eventTestRow(17, "/target"), eventTestRow(231, "/target")}
	t.Run("just acknowledged", func(t *testing.T) {
		_, h := eventServer(t, dir, 8192)
		var rows []store.Row
		for i := 257; i >= 0; i-- {
			path := "/items/" + fmt.Sprint(i)
			if i == 17 || i == 231 {
				path = "/target"
			}
			rows = append(rows, eventTestRow(i, path))
		}
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("replayed", func(t *testing.T) {
		_, h := eventServer(t, dir, 8192)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("retained selective search", func(t *testing.T) {
		s, h := eventServer(t, dir, 8192)
		if err := s.compact(t.Context(), compactionJob{cutoff: 258}); err != nil {
			t.Fatal(err)
		}
		if s.current.DictionaryRows != 258 {
			t.Fatalf("dictionary rows = %d, want 258", s.current.DictionaryRows)
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("work exhaustion", func(t *testing.T) {
		_, h := eventServer(t, dir, 1)
		w := eventRequest(t, h, http.MethodGet, eventURL)
		if w.Code != http.StatusServiceUnavailable || w.Body.String() != "query work budget exhausted\n" ||
			w.Header().Get("Bog-Next-Cursor") != "" || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
			t.Fatalf("events = %d %v %q", w.Code, w.Header(), w.Body)
		}
	})
}

func TestEventsRetainedCutoverAndRepair(t *testing.T) {
	dir := t.TempDir()
	early, late := eventTestRow(1, "/target"), eventTestRow(2, "/target")
	tie := late
	tie.Line = strings.Replace(tie.Line, " 200 102", " 201 102", 1)
	want := []store.Row{early, early, late, tie, late}
	bundle := filepath.Join(t.TempDir(), "bundle")
	t.Run("pinned view and successor", func(t *testing.T) {
		s, h := eventServer(t, dir, 1<<20)
		post := func(rows ...store.Row) {
			t.Helper()
			if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d %q", w.Code, w.Body)
			}
		}
		post(late, early, tie)
		req := httpapi.EventRequest{Start: eventEpoch, End: eventEpoch.Add(time.Minute),
			Filter: ingest.EventFilter{ClassUID: ingest.HTTPActivity, Path: "/target"}, Limit: 10}
		req.ScanBytes = s.EventScanBytes(req)
		held, err := s.OpenEvents(t.Context(), req, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := held.Close(); err != nil {
				t.Error(err)
			}
		}()
		post(late, early)
		if err := s.compact(t.Context(), compactionJob{cutoff: 3}); err != nil {
			t.Fatal(err)
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
		var rows []store.Row
		if err := held.Scan(t.Context(), req, nil, func(row httpapi.EventRow) error {
			rows = append(rows, row.Raw)
			return nil
		}); err != nil || !slices.Equal(rows, []store.Row{early, late, tie}) {
			t.Fatalf("held rows = %+v, %v", rows, err)
		}
		view, err := s.pinLocked(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(backup.ExportRecoveryView(t.Context(), testBackupView{&view.recoveryView}, bundle, wal.MaxTailBytes), view.close()); err != nil {
			t.Fatal(err)
		}
	})
	files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
	if err != nil || len(files) != 1 {
		t.Fatalf("segment indexes = %v, %v", files, err)
	}
	t.Run("absent", func(t *testing.T) {
		if err := os.Remove(files[0]); err != nil {
			t.Fatal(err)
		}
		_, h := eventServer(t, dir, 1<<20)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("corrupt", func(t *testing.T) {
		data, err := os.ReadFile(files[0])
		if err != nil || len(data) < 100 {
			t.Fatalf("rebuilt index = %d bytes, %v", len(data), err)
		}
		data[len(data)-1] ^= 1
		if err := os.WriteFile(files[0], data, 0600); err != nil {
			t.Fatal(err)
		}
		_, h := eventServer(t, dir, 1<<20)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("restore", func(t *testing.T) {
		restored := filepath.Join(t.TempDir(), "restored")
		if err := backup.Restore(t.Context(), bundle, restored); err != nil {
			t.Fatal(err)
		}
		_, h := eventServer(t, restored, 1<<20)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
}

func TestAuthenticationEventFiltersKeepRawIngest(t *testing.T) {
	_, h := eventServer(t, t.TempDir(), 8192)
	principal := func(i int, action, name string) store.Row {
		return store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Second),
			Line: fmt.Sprintf("Jan  2 00:00:%02d host sshd[42]: %s password for %s from 192.0.2.10 port 4242 ssh2", i, action, name)}
	}
	accepted, failed := principal(1, "Accepted", "ana"), principal(2, "Failed", "ana")
	raw := store.Row{TS: eventEpoch.Add(3 * time.Second), Line: "app queue=jobs depth=7"}
	if w := eventRequest(t, h, http.MethodPost, "/ingest", failed, raw, accepted, principal(2, "Failed", "bob")); w.Code != http.StatusNoContent {
		t.Fatalf("ingest = %d %q", w.Code, w.Body)
	}
	const prefix = "/events?class_uid=3002&user.name=ana&start=2026-01-02T00:00:01Z&end="
	for _, tt := range []struct {
		params string
		rows   []store.Row
		status []int
	}{
		{"2026-01-02T00:00:02Z", []store.Row{accepted}, []int{ingest.Success}},
		{"2026-01-02T00:00:03Z", []store.Row{accepted, failed}, []int{ingest.Success, ingest.Failure}},
		{"2026-01-02T00:00:03Z&status_id=2", []store.Row{failed}, []int{ingest.Failure}},
		{"2026-01-02T00:00:01Z", nil, nil},
	} {
		w := eventRequest(t, h, http.MethodGet, prefix+tt.params)
		if w.Code != http.StatusOK {
			t.Fatalf("event status = %d %q", w.Code, w.Body)
		}
		dec := json.NewDecoder(w.Body)
		for i, row := range tt.rows {
			var got struct {
				store.Row
				Event struct {
					Class  int `json:"class_uid"`
					Status int `json:"status_id"`
					User   struct{ Name string }
					Source struct{ IP string } `json:"src_endpoint"`
				}
			}
			if err := dec.Decode(&got); err != nil {
				t.Fatal(err)
			}
			if got.Row != row || got.Event.Status != tt.status[i] || got.Event.Class != ingest.Authentication ||
				got.Event.User.Name != "ana" || got.Event.Source.IP != "192.0.2.10" {
				t.Fatalf("unexpected event: %+v", got)
			}
		}
		if dec.More() {
			t.Fatal("extra authentication events")
		}
	}
	w := eventRequest(t, h, http.MethodGet, "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z&contains=queue")
	var got store.Row
	if w.Code != http.StatusOK {
		t.Fatalf("raw query = %d %q", w.Code, w.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got != raw {
		t.Fatalf("raw row = %+v, %v", got, err)
	}
}
