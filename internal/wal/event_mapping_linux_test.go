package wal

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestEventMappingCatchesUpWholeFramesOnSameInode(t *testing.T) {
	ctx := t.Context()
	newProjector := func(status int) *ingest.EventProjector {
		t.Helper()
		data := fmt.Appendf(nil, `{"mappings":[{"class_uid":3002,"pattern":"^lab login ","fields":{"user.name":"ana","status_id":%d}}]}`, status)
		projector, err := ingest.CompileEventMappings(data)
		if err != nil {
			t.Fatal(err)
		}
		return projector
	}
	l, err := OpenRuntimeWithProjector(t.TempDir(), newProjector(1), func(l *Log) error { return l.OpenOrdinary(nil) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := l.EnableEventSearch(ctx); err != nil {
		t.Fatal(err)
	}

	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	appendRow := func(suffix string) store.Row {
		t.Helper()
		row := store.Row{TS: ts, Line: "lab login " + suffix}
		data, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Append(data, []store.Row{row}); err != nil {
			t.Fatal(err)
		}
		return row
	}
	first := appendRow("first")
	before := mustCapture(t, l)
	root, dir := l.Directory()
	b, err := NewEventIndexBuild(root, dir, before, newProjector(2))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	if ok, err := b.CatchUp(ctx, before, false); err != nil || !ok {
		t.Fatalf("stage initial cut: %v, %v", ok, err)
	}
	var want []store.Row
	for i := range 5 {
		want = append(want, appendRow(strings.Repeat("x", i+1)))
	}
	staged := mustCapture(t, l)
	if ok, err := b.CatchUp(ctx, staged, true); err != nil || ok {
		t.Fatalf("too many frames for the final fence: %v, %v", ok, err)
	}
	if ok, err := b.CatchUp(ctx, staged, false); err != nil || !ok {
		t.Fatalf("catch up outside the fence: %v, %v", ok, err)
	}
	last := appendRow("at cutover")
	final := store.Row{TS: ts, Line: "lab login prepared before cutover"}
	payload, err := json.Marshal(final)
	if err != nil {
		t.Fatal(err)
	}
	validated, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := l.beginPreparation(nil, int64(len(payload))+frameHeader)
	if err != nil {
		t.Fatal(err)
	}
	prepared, prepErr := l.prepareValidatedBatch(validated, opts)
	pending := true
	defer func() {
		if pending {
			_ = l.finishPreparation(prepared, errors.New("test abandoned preparation"))
		}
	}()
	if prepErr != nil || len(prepared.postings) == 0 {
		t.Fatalf("preparation with old mapping = %d postings, %v", len(prepared.postings), prepErr)
	}
	replacement := l.BeginReplacement()
	cutover := mustCapture(t, l)
	if ok, err := b.CatchUp(ctx, cutover, true); err != nil || !ok {
		replacement.Close()
		t.Fatalf("catch up under fence: %v, %v", ok, err)
	}
	release := replacement.InstallEventIndex(b)
	replacement.Close()
	if err := release(); err != nil {
		t.Fatal(err)
	}
	pending = false
	if err := l.finishPreparation(prepared, prepErr); err != nil {
		t.Fatal(err)
	}
	after := mustCapture(t, l)
	if before.Identity() != after.Identity() {
		t.Fatal("mapping publication changed raw WAL inode")
	}

	check := func(capture *Capture, status int, want []store.Row) {
		t.Helper()
		key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: status}}).TailIndexKey()
		var got []store.Row
		err := capture.EventRuns(ts, ts.Add(time.Second), nil, func(run ingest.EventRun) error {
			i, err := run.Seek(key, ts, nil)
			if err != nil || i == run.Count {
				return err
			}
			posting, err := run.Read(i, nil)
			if err != nil || posting.Key != key {
				return err
			}
			row, err := run.Load(posting, nil)
			if err == nil {
				if posting.Ordinal != uint64(len(got)) {
					t.Errorf("ordinal %d, want %d", posting.Ordinal, len(got))
				}
				got = append(got, row)
			}
			return err
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("status %d posting rows %v, want %v, err %v", status, got, want, err)
		}
	}
	check(before, 1, []store.Row{first})
	check(cutover, 1, append(append([]store.Row{first}, want...), last))
	check(after, 1, nil)
	check(after, 2, append(append([]store.Row{first}, want...), last, final))
}
