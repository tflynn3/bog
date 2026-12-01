package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func assertFileFollowErrorsJSON(t *testing.T, body []byte, want string) {
	t.Helper()
	var status struct {
		Errors json.RawMessage `json:"file_follow_errors"`
	}
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatalf("decode status %s: %v", body, err)
	}
	var gotEntries, wantEntries []map[string]json.RawMessage
	if err := json.Unmarshal([]byte(want), &wantEntries); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(status.Errors, &gotEntries); err != nil || !reflect.DeepEqual(gotEntries, wantEntries) {
		t.Fatalf("file_follow_errors = %s, want %s (decode error: %v)", status.Errors, want, err)
	}
}

func TestStandaloneFileFollowStatus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []FileFollowError
		want    string
	}{
		{name: "nil snapshot", want: `[]`},
		{name: "empty snapshot", entries: []FileFollowError{}, want: `[]`},
		{
			name: "paused",
			entries: []FileFollowError{
				{Path: "/var/log/app.log", Reason: "previous_file_missing", CommittedOffsetBytes: 38},
				{Path: "/var/log/worker.log", Reason: "previous_file_missing", CommittedOffsetBytes: 0},
			},
			want: `[{"path":"/var/log/app.log","reason":"previous_file_missing","committed_offset_bytes":38},{"path":"/var/log/worker.log","reason":"previous_file_missing","committed_offset_bytes":0}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewDatabaseStatusHandler(func(context.Context) (BrowserStatus, error) {
				return BrowserStatus{Database: DatabaseStatus{Health: "online", WriteStatus: WriteReady}}, nil
			}, func() []FileFollowError { return tc.entries })
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/statusz", nil))
			if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json" || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("GET /statusz = %d %v %s", w.Code, w.Header(), w.Body)
			}
			assertFileFollowErrorsJSON(t, w.Body.Bytes(), tc.want)
			var db DatabaseStatus
			if err := json.Unmarshal(w.Body.Bytes(), &db); err != nil || db.Health != "online" || db.WriteStatus != WriteReady {
				t.Fatalf("database status = %+v, decode error = %v", db, err)
			}
		})
	}
}

func TestDatabaseStatusSkipsFileSnapshotOnRejection(t *testing.T) {
	for _, tc := range []struct {
		method, allow string
		status, calls int
	}{
		{http.MethodGet, "", http.StatusServiceUnavailable, 1},
		{http.MethodHead, http.MethodGet, http.StatusMethodNotAllowed, 0},
		{http.MethodPost, http.MethodGet, http.StatusMethodNotAllowed, 0},
	} {
		t.Run(tc.method, func(t *testing.T) {
			calls := 0
			h := NewDatabaseStatusHandler(func(context.Context) (BrowserStatus, error) {
				calls++
				return BrowserStatus{}, errors.New("status unavailable")
			}, func() []FileFollowError {
				t.Fatal("unexpected file follow snapshot")
				return nil
			})
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(tc.method, "/statusz", nil))
			if w.Code != tc.status || w.Header().Get("Allow") != tc.allow || calls != tc.calls {
				t.Fatalf("%s /statusz = %d %v %s, provider calls = %d", tc.method, w.Code, w.Header(), w.Body, calls)
			}
		})
	}
}
