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
