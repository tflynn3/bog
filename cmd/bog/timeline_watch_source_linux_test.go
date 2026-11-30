//go:build linux

package main

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestRetainedTimelineWatchSource(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(t.TempDir())
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })

	t0 := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	var rows []store.Row
	for i := range 570 {
		rows = append(rows, store.Row{
			TS:   t0.Add(time.Duration(i*11%35) * time.Second),
			Line: fmt.Sprintf("INFO service=orders request_id=r-7 phase=retry row=%03d", i),
		})
	}
	appendRange := func(lo, hi int) {
		t.Helper()
		batch := rows[lo:hi]
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, batch), batch))
	}
	for _, bounds := range [][2]int{{0, 1}, {1, 212}, {212, 219}, {219, 431}} {
		appendRange(bounds[0], bounds[1])
	}
	open := func() httpapi.TimelineWatchCapture {
		t.Helper()
		c, err := s.OpenTimelineWatch(ctx, store.NewQueryWork(ctx, 100))
		requireCheckpointOK(t, err)
		t.Cleanup(func() { requireCheckpointOK(t, c.Close()) })
		return c
	}

	original := open()
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 212}))
	appendRange(431, 570)
	mixed := open()
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 431}))
	newest := open()

	filter := httpapi.PageFilter{Start: t0.Add(5 * time.Second), End: t0.Add(25 * time.Second)}
	want := func(lo, hi uint64) []httpapi.TimelineWatchRow {
		var selected []httpapi.TimelineWatchRow
		for n := lo; n < hi; n++ {
			row := rows[n]
			if !row.TS.Before(filter.Start) && row.TS.Before(filter.End) {
				selected = append(selected, watchSourceRow(n, row))
			}
		}
		return selected
	}
	order := func(a, b httpapi.TimelineWatchRow) int { return a.Position.Compare(b.Position) }
	for _, tc := range []struct {
		name    string
		capture httpapi.TimelineWatchCapture
		head    uint64
	}{
		{"original suffix pinned through cutover", original, 431},
		{"mixed history and suffix pinned through cutover", mixed, 570},
		{"new generation and rebased suffix", newest, 570},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if head := tc.capture.NextOrdinal(); head != tc.head {
				t.Fatalf("pinned append boundary = %d, want %d", head, tc.head)
			}
			var baseline []httpapi.TimelineWatchRow
			requireCheckpointOK(t, tc.capture.Baseline(ctx, filter, nil, func(row httpapi.TimelineWatchRow) error {
				baseline = append(baseline, row)
				return nil
			}))
			full := want(0, tc.head)
			slices.SortFunc(full, order)
			if !slices.Equal(baseline, full) {
				t.Fatalf("baseline got %d ordered rows, want %d", len(baseline), len(full))
			}

			const first, limit = 195, 37
			through := tc.head - 15 // Clip inside a committed frame or segment.
			for lo := uint64(first); lo < through; {
				var got []httpapi.TimelineWatchRow
				next, err := tc.capture.Delta(ctx, filter, lo, through, limit, nil, func(row httpapi.TimelineWatchRow) error {
					got = append(got, row)
					return nil
				})
				requireCheckpointOK(t, err)
				end := min(lo+limit, through)
				slices.SortFunc(got, func(a, b httpapi.TimelineWatchRow) int {
					return cmp.Compare(a.Position.Ordinal, b.Position.Ordinal)
				})
				if expect := want(lo, end); next != end || !slices.Equal(got, expect) {
					t.Fatalf("delta [%d, %d) returned %d rows and next %d, want %d rows and next %d", lo, end, len(got), next, len(expect), end)
				}
				lo = next
			}

			for _, cutoff := range []uint64{160, 212, 240, tc.head} {
				ordered := want(0, cutoff)
				slices.SortFunc(ordered, order)
				for i := range ordered {
					match := ordered[i]
					got, err := tc.capture.Neighbors(ctx, filter, cutoff, match.Position, nil)
					requireCheckpointOK(t, err)
					var expected httpapi.TimelineWatchNeighbors
					if i > 0 {
						expected.Previous, expected.HasPrevious = ordered[i-1], true
					}
					if i+1 < len(ordered) {
						expected.Next, expected.HasNext = ordered[i+1], true
					}
					if got != expected {
						t.Fatalf("neighbors of %+v before %d = %+v, want %+v", match, cutoff, got, expected)
					}
				}
			}
		})
	}
}
