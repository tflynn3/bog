package wal

import (
	"slices"
	"testing"
	"time"

	"bog/internal/store"
)

func TestRecentPageRowsFallBackAfterEviction(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	l.EnableRecentPageRows()
	wire, want := testBatch(t, "  original 雪 \"log\"  ")
	batch, err := store.DecodeValidatedBatch(wire)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	view := mustCapture(t, l)
	frame := &view.lease.frames[0]
	check := func(cached bool) {
		t.Helper()
		if hit := view.lease.recent.lookup(frame) != nil; hit != cached {
			t.Fatalf("cache hit = %t, want %t", hit, cached)
		}
		ctx := t.Context()
		work := store.NewQueryWork(ctx, 1000)
		var got []store.Row
		err := view.ScanRecentPage(ctx, want[0].TS, want[0].TS.Add(time.Nanosecond), "", nil, work, func(ordinal uint64, row store.Row) error {
			if ordinal != 0 {
				t.Errorf("snapshot ordinal = %d, want 0", ordinal)
			}
			got = append(got, row)
			return nil
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("snapshot = %v, %v, want %v", got, err, want)
		}
	}
	check(true)
	for range recentFrameSlots {
		if err := l.AppendValidated(batch); err != nil {
			t.Fatal(err)
		}
	}
	check(false)
}
