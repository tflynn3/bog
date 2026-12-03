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
		got := decodeCheckpointStatus(t, out.Header(), out.Body.Bytes())
		if out.Code != http.StatusOK || got != want {
			t.Fatalf("status = %d %+v, want %d %+v", out.Code, got, http.StatusOK, want)
		}
	}
	assertStatus(checkpointStatus{})
	rows := checkpointTestRows(400)
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	assertStatus(checkpointStatus{}) // Committed WAL rows are not checkpoint bytes.
	pin, err := s.wal.Capture(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, pin.Release()) })
	suffix := checkpointTestRows(2)
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, suffix), suffix))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
	requireCheckpointOK(t, s.reclaim(ctx))
	m := selectedCheckpointManifest(t, s)
	want := checkpointStatus{
		Rows: 400, ArchivedRows: 400, ArchiveCount: 1, OldestArchiveID: m.Segments[0].Name, DictionaryRows: 400, PackedRows: 400,
		DecodedBytes: rawCheckpointBytes(t, rows, 0),
		StoredBytes:  checkpointFileBytes(t, s, m),
	}
	assertStatus(want)
	if _, err := s.root.Stat("bog.wal"); err != nil {
		t.Fatalf("ordinary WAL vanished while pinned: %v", err)
	}

	requireCheckpointOK(t, pin.Release())
	requireCheckpointOK(t, s.reclaim(ctx))
	want.OrdinaryWALRetired = true
	assertStatus(want)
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
	dictionaryRows := checkpointTestRows(180)
	appendOrdinary(dictionaryRows)
	var middle *checkpoint.Manifest
	func() {
		var db store.Store
		log, err := wal.Open(dir, &db)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, log.Close()) }()
		c, err := log.Capture(ctx)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, c.Release()) }()
		root, dirFile := log.Directory()
		p := checkpoint.NewDictionaryPublisher(root, dirFile, retainedBudget(false))
		sum, err := rangeDigest(c, 0, c.CommittedEnd())
		requireCheckpointOK(t, err)
		middle, err = p.PublishCaptured(ctx, c, c.CommittedEnd(), old, c.NextOrdinal(), fmt.Sprintf("%x", sum))
		requireCheckpointOK(t, err)
	}()
	if len(middle.Segments) != 2 || middle.Segments[1].DecodedSize == 0 {
		t.Fatalf("expected one v2 segment: %+v", middle.Segments)
	}
	appendOrdinary(newRows)
	want := slices.Concat(rawRows, dictionaryRows, newRows)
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
		out := request("/checkpointz")
		status := decodeCheckpointStatus(t, out.Header(), out.Body.Bytes())
		current := selectedCheckpointManifest(t, s)
		if len(current.Segments) != 3 || !slices.Equal(current.Segments[:2], middle.Segments) || current.Segments[2].DecodedSize == 0 {
			t.Fatalf("startup did not carry forward the raw segment: %+v", current.Segments)
		}
		expected := checkpointStatus{
			Rows: 782, ArchivedRows: 782, DictionaryRows: 780, PackedRows: 600, OrdinaryWALRetired: true,
			DecodedBytes: uint64(old.Segments[0].Size+middle.Segments[1].DecodedSize) + rawCheckpointBytes(t, newRows, 182),
			StoredBytes:  checkpointFileBytes(t, s, current),
		}
		if status != expected {
			t.Fatalf("mixed checkpoint status = %+v, want %+v", status, expected)
		}
		ratio := browserStatusField(t, request("/").Body.Bytes(), "checkpoint-compression-ratio")
		if want := fmt.Sprintf("%.2f", float64(expected.DecodedBytes)/float64(expected.StoredBytes)); ratio != want {
			t.Fatalf("mixed checkpoint page ratio = %q, want %q", ratio, want)
		}

		const start, end = "2025-01-01T00:00:00Z", "2025-01-02T00:00:00Z"
		params := "/query?start=" + start + "&end=" + end + "&contains=sshd&limit=23"
		paging := "&page=1"
		var got []store.Row
		for pages := 0; pages < 40; pages++ {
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

func decodeCheckpointStatus(t *testing.T, header http.Header, body []byte) checkpointStatus {
	t.Helper()
	if ct, cache := header.Get("Content-Type"), header.Get("Cache-Control"); ct != "application/json" || cache != "no-store" {
		t.Fatalf("/checkpointz headers: %v", header)
	}
	// Check that zero totals are present as numeric fields at bootstrap.
	var fields map[string]json.RawMessage
	requireCheckpointOK(t, json.Unmarshal(body, &fields))
	for _, name := range []string{"rows", "archived_rows", "dictionary_rows", "packed_rows", "ordinary_wal_retired", "decoded_bytes", "stored_bytes", "uncompressed_bytes"} {
		if v := fields[name]; len(v) == 0 || bytes.Equal(v, []byte("null")) {
			t.Fatalf("/checkpointz lacks %s: %s", name, body)
		}
	}
	var got checkpointStatus
	requireCheckpointOK(t, json.Unmarshal(body, &got))
	var alias uint64
	requireCheckpointOK(t, json.Unmarshal(fields["uncompressed_bytes"], &alias))
	if alias != got.DecodedBytes {
		t.Fatalf("uncompressed_bytes = %d, decoded_bytes = %d", alias, got.DecodedBytes)
	}
	return got
}

func selectedCheckpointManifest(t *testing.T, s *retained) *checkpoint.Manifest {
	t.Helper()
	buf, _, err := s.readManifest(s.manifest)
	requireCheckpointOK(t, err)
	m, _, err := checkpoint.DecodeManifest(buf)
	requireCheckpointOK(t, err)
	return m
}

func checkpointFileBytes(t *testing.T, s *retained, m *checkpoint.Manifest) uint64 {
	t.Helper()
	var total uint64
	for _, segment := range m.Segments {
		info, err := s.root.Stat(segment.Name)
		requireCheckpointOK(t, err)
		total += uint64(info.Size())
	}
	return total
}

func rawCheckpointBytes(t *testing.T, rows []store.Row, firstOrdinal uint64) uint64 {
	t.Helper()
	block := make([]checkpoint.BlockRow, len(rows))
	for i, row := range rows {
		block[i] = checkpoint.BlockRow{Row: row, Ordinal: firstOrdinal + uint64(i)}
	}
	raw, err := checkpoint.EncodeBlock(block)
	requireCheckpointOK(t, err)
	return uint64(len(raw))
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
	for pages := 0; pages < 40; pages++ {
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
