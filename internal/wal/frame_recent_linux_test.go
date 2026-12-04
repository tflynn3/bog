package wal

import (
	"bytes"
	"slices"
	"strings"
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

func TestRecentUnorderedFrameMatchesVerifiedRows(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	l.EnableRecentPageRows()
	payload, want := testBatch(t, "  original 雪 \"log\"  ")
	start := want[0].TS
	stop := start.Add(time.Second)
	outside := bytes.Replace(payload, []byte(start.Format(time.RFC3339Nano)), []byte(stop.Format(time.RFC3339Nano)), 1)
	input := bytes.Join([][]byte{outside, payload, payload, payload}, []byte("\n"))
	batch, err := store.DecodeBorrowedValidatedBatch(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	clear(input) // The decoded cache never borrows the HTTP body.
	view := mustCapture(t, l)
	frame := &view.lease.frames[0]
	if frame.Ordered || view.lease.recent.lookup(frame) == nil {
		t.Fatal("unordered frame was not cached")
	}
	for _, tt := range []struct {
		name    string
		literal string
		after   *store.TailPosition
		want    []uint64
	}{
		{name: "half open", want: []uint64{1, 2, 3}},
		{name: "tied position", literal: "雪 \"log\"", after: &store.TailPosition{Time: start, Ordinal: 2}, want: []uint64{3}},
		{name: "exact case", literal: "Original"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, cached := range []bool{true, false} {
				scan := view.ScanLiteral
				if cached {
					scan = view.ScanRecentPage
				}
				var got []uint64
				ctx := t.Context()
				err := scan(ctx, start, stop, tt.literal, tt.after, store.NewQueryWork(ctx, 1000), func(ordinal uint64, row store.Row) error {
					if row != want[0] {
						t.Errorf("ordinal %d returned %+v, want %+v", ordinal, row, want[0])
					}
					got = append(got, ordinal)
					return nil
				})
				if err != nil || !slices.Equal(got, tt.want) {
					t.Fatalf("cache enabled=%t: ordinals %v, %v, want %v", cached, got, err, tt.want)
				}
			}
		})
	}
}

func TestRecentFrameCacheEvictsByBytes(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	l.EnableRecentPageRows()
	wire, _ := testBatch(t, strings.Repeat("exact log text ", 12_000))
	batch, err := store.DecodeValidatedBatch(wire)
	if err != nil {
		t.Fatal(err)
	}
	for i := range recentFrameSlots {
		if err := l.AppendValidated(batch); err != nil {
			t.Fatal(err)
		}
		c := l.recentRows
		if c.bytes > recentCacheBytes || c.count > recentFrameSlots {
			t.Fatalf("append %d kept %d rows in %d bytes", i, c.count, c.bytes)
		}
		if c.lookup(&l.frames[i]) == nil {
			t.Fatalf("append %d should fit in the variable-size cache", i)
		}
	}
	c := l.recentRows
	if c.lookup(&l.frames[0]) != nil || c.count == recentFrameSlots {
		t.Fatal("byte limit did not evict the oldest frame")
	}
}
