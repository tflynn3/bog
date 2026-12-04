package main

import (
	"slices"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestRecentRawPageAcrossCheckpointSelection(t *testing.T) {
	s := openRawLiteralTestStorage(t)
	ctx := t.Context()
	stamp := packedJourneyStart
	old := store.Row{TS: stamp, Line: "  雪 \"first\"\t"}
	tie := store.Row{TS: stamp, Line: "next\\line"}
	outside := store.Row{TS: stamp.Add(time.Microsecond), Line: "outside"}
	later := store.Row{TS: stamp, Line: "later commit"}
	appendRows := func(rows ...store.Row) {
		t.Helper()
		batch, err := store.DecodeOwnedValidatedBatch(encodeCheckpointBatch(t, rows))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))
	}
	appendRows(old, tie, outside)

	s.mu.Lock()
	predecessor, err := s.pinLocked(ctx)
	s.mu.Unlock()
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, predecessor.close()) }()

	req := httpapi.PageRequest{Filter: httpapi.PageFilter{Start: stamp, End: outside.TS}, Limit: 500}
	page := func() httpapi.PageResult {
		t.Helper()
		result, err := s.Page(ctx, req, store.NewQueryWork(ctx, httpapi.DefaultQueryWorkBudget))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.Release(result.Capture))
		return result
	}
	check := func(result httpapi.PageResult, want ...store.Row) {
		t.Helper()
		var got []store.Row
		ordinals := []uint64{0, 1, 3}
		for i, row := range result.Rows {
			got = append(got, row.Row)
			if i >= len(ordinals) {
				t.Fatalf("unexpected position %q", row.Position)
			}
			if expected := pagePosition(stamp, ordinals[i]); row.Position != expected {
				t.Errorf("position %d = %q, want %q", i, row.Position, expected)
			}
		}
		if result.More || !slices.Equal(got, want) {
			t.Fatalf("page = %q (more=%v), want %q", got, result.More, want)
		}
	}
	check(page(), old, tie)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 3}))
	appendRows(later)
	check(page(), old, tie, later)
	pinned, err := predecessor.localPage(ctx, req, nil, store.NewQueryWork(ctx, httpapi.DefaultQueryWorkBudget))
	requireCheckpointOK(t, err)
	check(pinned, old, tie)
}

func TestOrdinaryRawPageTransfersPinWithoutRegisteringCapture(t *testing.T) {
	s := openRawLiteralTestStorage(t)
	ctx := t.Context()
	row := store.Row{TS: packedJourneyStart, Line: "selected after the ordinary page opens"}
	batch, err := store.DecodeOwnedValidatedBatch(encodeCheckpointBatch(t, []store.Row{row}))
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))

	req := httpapi.PageRequest{Filter: httpapi.PageFilter{Start: row.TS, End: row.TS.Add(time.Nanosecond)},
		Limit: 2, LastPositionOnly: true, AllowDirectRelease: true}
	observed, err := s.Page(ctx, req, store.NewQueryWork(ctx, httpapi.DefaultQueryWorkBudget))
	requireCheckpointOK(t, err)
	if observed.Capture == "" || observed.ReleaseTransient != nil {
		t.Fatal("capacity observation requires a registered capture")
	}
	requireCheckpointOK(t, s.Release(observed.Capture))

	s.auto = true // Exercise the automatic serving path with explicit checkpoint timing.
	page, err := s.Page(ctx, req, store.NewQueryWork(ctx, httpapi.DefaultQueryWorkBudget))
	requireCheckpointOK(t, err)
	if page.ReleaseTransient == nil {
		t.Fatal("ordinary page did not transfer a pin")
	}
	t.Cleanup(func() {
		if page.ReleaseTransient != nil {
			requireCheckpointOK(t, page.ReleaseTransient())
		}
	})
	if page.Capture != "" || page.More || len(page.Rows) != 1 || page.Rows[0].Row != row {
		t.Fatalf("unexpected ordinary page %+v", page.Rows)
	}
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
	if len(s.retired) != 1 || drained(s.retired[0].generation.Drained) || drained(s.retired[0].tail.Drained) {
		t.Fatal("checkpoint retired the pinned view before delivery")
	}
	requireCheckpointOK(t, page.ReleaseTransient())
	page.ReleaseTransient = nil
	if !drained(s.retired[0].generation.Drained) || !drained(s.retired[0].tail.Drained) {
		t.Fatal("retired view remained pinned after delivery")
	}
}
