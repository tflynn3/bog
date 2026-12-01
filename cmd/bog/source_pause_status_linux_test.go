package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

type fakePausedFileVisitor func(func(project, path string, committedOffsetBytes int64))

func (f fakePausedFileVisitor) visitPausedFiles(visit func(project, path string, committedOffsetBytes int64)) {
	f(visit)
}

func TestStandalonePausedFileStatusKeepsCommittedHistorySearchable(t *testing.T) {
	c, err := parseFlags([]string{"-data-dir", privateDataDir(t)}, io.Discard)
	requireCheckpointOK(t, err)
	storage, err := openServingStorage(t.Context(), c, nil)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, boundedShutdown(storage.close)) })
	probe, err := storage.active.root.Open(".")
	requireCheckpointOK(t, err)

	const path = "/var/log/app.log"
	paused := false
	snapshot := fileFollowErrorsSnapshot(fakePausedFileVisitor(func(visit func(string, string, int64)) {
		if paused {
			visit("", path, 38)
		}
	}))
	h, api := newStorageHandlerWithFileFollowStatus(t.Context(), c, storage, probe, false, snapshot)
	t.Cleanup(func() { requireCheckpointOK(t, errors.Join(boundedShutdown(api.Close), probe.Close())) })
	request := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body)))
		if w.Code != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, w.Code, w.Body, want)
		}
		return w
	}
	status := func() []httpapi.FileFollowError {
		t.Helper()
		w := request(http.MethodGet, "/statusz", "", http.StatusOK)
		var got struct {
			Entries []httpapi.FileFollowError `json:"file_follow_errors"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Entries == nil {
			t.Fatalf("status = %s, decode error = %v", w.Body, err)
		}
		return got.Entries
	}

	row := store.Row{TS: time.Date(2026, 1, 2, 3, 4, 1, 0, time.UTC), Line: "2026-01-02T03:04:01Z INFO api started"}
	payload, err := json.Marshal(row)
	requireCheckpointOK(t, err)
	request(http.MethodPost, "/ingest", string(payload)+"\n", http.StatusNoContent)
	paused = true
	want := []httpapi.FileFollowError{{Path: path, Reason: "previous_file_missing", CommittedOffsetBytes: 38}}
	for range 3 {
		if got := status(); !slices.Equal(got, want) {
			t.Fatalf("paused status = %+v, want %+v", got, want)
		}
		request(http.MethodGet, "/healthz", "", http.StatusOK)
		out := request(http.MethodGet, "/query?start=2026-01-02T03:04:00Z&end=2026-01-02T03:05:00Z&limit=10", "", http.StatusOK)
		requireRawEventRows(t, out.Body, []store.Row{row})
	}
	paused = false
	if got := status(); len(got) != 0 {
		t.Fatalf("cleared status = %+v, want []", got)
	}
}

func TestSharedPausedFileStatusPreservesInstallationStatus(t *testing.T) {
	storage, err := openProjectVolumes(t.Context(), privateDataDir(t), "", []string{"api"}, nil)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, boundedShutdown(storage.close)) })

	const path = "/var/log/api.log"
	paused := true
	snapshot := fileFollowErrorsSnapshot(fakePausedFileVisitor(func(visit func(string, string, int64)) {
		if paused {
			visit("api", path, 38)
		}
	}))
	schedule := &httpapi.BackupScheduleStatus{LatestVerified: &httpapi.VerifiedBackupStatus{Name: "scheduled"}}
	status := storage.statusProvider(nil, nil, func() *httpapi.BackupScheduleStatus { return schedule }, snapshot)
	for _, want := range [][]httpapi.FileFollowError{
		{{Project: "api", Path: path, Reason: "previous_file_missing", CommittedOffsetBytes: 38}},
		{},
	} {
		got, err := status(t.Context())
		requireCheckpointOK(t, err)
		if got.FileFollowErrors == nil || !slices.Equal(got.FileFollowErrors, want) ||
			got.RawSearchStatus != httpapi.RawSearchReady || got.BackupSchedule != schedule {
			t.Fatalf("installation status = %+v, want file follow errors %+v, ready raw search and scheduled backup", got, want)
		}
		paused = false
	}
}

func TestFileFollowErrorsSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group any
	}{
		{name: "absent group"},
		{name: "unsupported group", group: struct{}{}},
		{name: "empty follower group", group: &followers{}},
		{name: "no pauses", group: fakePausedFileVisitor(func(func(string, string, int64)) {})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := fileFollowErrorsSnapshot(tc.group)(); got == nil || len(got) != 0 {
				t.Fatalf("snapshot = %#v, want a non-nil empty slice", got)
			}
		})
	}

	paused := true
	snapshot := fileFollowErrorsSnapshot(fakePausedFileVisitor(func(visit func(string, string, int64)) {
		if paused {
			visit("", "/var/log/app.log", 38)
			visit("ops", "/var/log/worker.log", 1<<40)
		}
	}))
	want := []httpapi.FileFollowError{
		{Path: "/var/log/app.log", Reason: "previous_file_missing", CommittedOffsetBytes: 38},
		{Project: "ops", Path: "/var/log/worker.log", Reason: "previous_file_missing", CommittedOffsetBytes: 1 << 40},
	}
	var requests sync.WaitGroup
	for range 16 {
		requests.Go(func() {
			got := snapshot()
			if !slices.Equal(got, want) {
				t.Errorf("snapshot = %#v, want %#v", got, want)
				return
			}
			got[0] = httpapi.FileFollowError{}
		})
	}
	requests.Wait()
	paused = false
	if got := snapshot(); got == nil || len(got) != 0 {
		t.Fatalf("snapshot after clearing pause = %#v, want a non-nil empty slice", got)
	}
}
