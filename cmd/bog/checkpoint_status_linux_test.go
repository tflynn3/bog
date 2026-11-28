package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestCheckpointStatusWaitsForOrdinaryCapture(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(t.TempDir())
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	assertStatus := func(want checkpointStatus) {
		t.Helper()
		out := httptest.NewRecorder()
		s.checkpointStatusHandler(out, httptest.NewRequest(http.MethodGet, "/checkpointz", nil))
		var got checkpointStatus
		requireCheckpointOK(t, json.Unmarshal(out.Body.Bytes(), &got))
		if out.Code != 200 || got != want {
			t.Fatalf("status = %d %+v, want 200 %+v", out.Code, got, want)
		}
	}
	assertStatus(checkpointStatus{})
	rows := checkpointTestRows(400)
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	pin, err := s.wal.Capture(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, pin.Release()) })
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
	requireCheckpointOK(t, s.reclaim(ctx))
	assertStatus(checkpointStatus{Rows: 400, DictionaryRows: 400})
	if _, err := s.root.Stat("bog.wal"); err != nil {
		t.Fatalf("ordinary WAL vanished while pinned: %v", err)
	}

	requireCheckpointOK(t, pin.Release())
	requireCheckpointOK(t, s.reclaim(ctx))
	assertStatus(checkpointStatus{400, 400, true})
	if _, err := s.root.Lstat("bog.wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ordinary WAL still present: %v", err)
	}
}

func TestMixedCheckpointStartupAndBackup(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	newRows := checkpointTestRows(600)
	rawRows := []store.Row{
		{TS: newRows[1].TS, Line: "raw before dictionary at the tied timestamp"},
		{TS: newRows[0].TS, Line: "raw before dictionary backfill"},
	}
	appendOrdinary := func(rows []store.Row) {
		t.Helper()
		payload := encodeCheckpointBatch(t, rows)
		var db store.Store
		log, err := wal.Open(dir, &db)
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, errors.Join(log.Append(payload, rows), log.Close()))
	}
	appendOrdinary(rawRows)
	legacy, err := checkpoint.OpenLegacy(dir)
	requireCheckpointOK(t, err)
	old, err := legacy.Publish()
	requireCheckpointOK(t, errors.Join(err, legacy.Close()))
	appendOrdinary(newRows)
	want := append(slices.Clone(rawRows), newRows...)
	slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })

	run := func(path string, export bool) {
		t.Helper()
		s, err := openRetained(path)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
		c, err := parseFlags(nil, io.Discard)
		requireCheckpointOK(t, err)
		probe, err := s.root.Open(".")
		requireCheckpointOK(t, err)
		probeCtx, stop := context.WithCancel(ctx)
		handler, api := newReadyHandler(probeCtx, c, s, probe, false)
		defer func() {
			stop()
			requireCheckpointOK(t, errors.Join(api.Close(context.Background()), probe.Close()))
		}()
		request := func(path string) *httptest.ResponseRecorder {
			t.Helper()
			out := httptest.NewRecorder()
			handler.ServeHTTP(out, httptest.NewRequest(http.MethodGet, path, nil))
			if out.Code != 200 {
				t.Fatalf("GET %s returned %d: %s", path, out.Code, out.Body)
			}
			return out
		}
		var status checkpointStatus
		requireCheckpointOK(t, json.Unmarshal(request("/checkpointz").Body.Bytes(), &status))
		if status != (checkpointStatus{602, 600, true}) {
			t.Fatalf("mixed checkpoint status = %+v", status)
		}
		buf, _, err := s.readManifest(s.manifest)
		requireCheckpointOK(t, err)
		current, _, err := checkpoint.DecodeManifest(buf)
		requireCheckpointOK(t, err)
		if len(current.Segments) < 2 || current.Segments[0] != old.Segments[0] || current.Segments[1].DecodedSize == 0 {
			t.Fatalf("startup did not carry forward the raw segment: %+v", current.Segments)
		}

		const start, end = "2025-01-01T00:00:00Z", "2025-01-02T00:00:00Z"
		params := "/query?start=" + start + "&end=" + end + "&contains=sshd&limit=23"
		paging := "&page=1"
		var got []store.Row
		for pages := 0; pages < 30; pages++ {
			out := request(params + paging)
			rows, err := store.Decode(out.Body.Bytes())
			requireCheckpointOK(t, err)
			got = append(got, rows...)
			next := out.Header().Get("Bog-Next-Cursor")
			if next == "" {
				break
			}
			paging = "&cursor=" + next
		}
		var filtered []store.Row
		for _, row := range want {
			if strings.Contains(row.Line, "sshd") {
				filtered = append(filtered, row)
			}
		}
		if !slices.Equal(got, filtered) {
			t.Fatalf("live filtered query returned %d rows, want %d exact rows", len(got), len(filtered))
		}
		if !export {
			return
		}
		view, err := s.pinLocked(ctx)
		requireCheckpointOK(t, err)
		bundle := filepath.Join(t.TempDir(), "bundle")
		err = backup.ExportRecoveryView(ctx, testBackupView{&view.recoveryView}, bundle, wal.MaxTailBytes)
		requireCheckpointOK(t, errors.Join(err, view.close()))
		restored := filepath.Join(t.TempDir(), "restored")
		requireCheckpointOK(t, backup.Restore(ctx, bundle, restored))
		verifyMixedBackup(t, restored, want)
		active, err := openRetained(restored)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, active.close(context.Background())) }()
		if active.checkpointStatus() != status {
			t.Fatalf("writable restore status = %+v, want %+v", active.checkpointStatus(), status)
		}
	}
	run(dir, true)
	run(dir, false)
}

func verifyMixedBackup(t *testing.T, restored string, want []store.Row) {
	t.Helper()
	ctx := t.Context()
	reader, err := backup.OpenRestored(ctx, restored)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, reader.Close()) }()
	start := want[0].TS
	query := backup.Query{Start: start, End: start.Add(time.Hour)}
	var got []store.Row
	for pages := 0; pages < 30; pages++ {
		rows, next, err := reader.QueryPage(ctx, query, 23)
		requireCheckpointOK(t, err)
		for _, row := range rows {
			got = append(got, row.Row)
		}
		if next == nil {
			break
		}
		query.After = next
	}
	if !slices.Equal(got, want) {
		t.Fatalf("offline query returned %d rows, want %d exact rows", len(got), len(want))
	}
}

func checkpointTestRows(n int) []store.Row {
	rows := make([]store.Row, n)
	start := time.Date(2025, 1, 1, 0, 0, 0, 123456, time.UTC)
	for i := range rows {
		ts := start.Add(time.Duration((i/2)^1) * time.Millisecond)
		source := "kernel"
		if i%4 < 2 {
			source = "sshd"
		}
		rows[i] = store.Row{
			TS: ts, Line: fmt.Sprintf("%s %s request=%04x msg=日本語\n\x00 %s", source, ts.Format("2006-01-02T15:04:05.000Z"), i/2, strings.Repeat("a", 80)),
		}
	}
	return rows
}

func encodeCheckpointBatch(t *testing.T, rows []store.Row) []byte {
	t.Helper()
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	for _, row := range rows {
		requireCheckpointOK(t, encoder.Encode(row))
	}
	return data.Bytes()
}

func requireCheckpointOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
