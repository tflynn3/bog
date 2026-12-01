package history

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

func TestWatchReplayScratchAcrossCaptures(t *testing.T) {
	ctx := t.Context()
	fixture := func(prefix string) (string, [][]checkpoint.BlockRow) {
		runs := make([][]checkpoint.BlockRow, 2)
		for run := range runs {
			for i := range 2048 {
				// The runs interleave ordinals, have tied timestamps, and
				// have gaps between eligible ranges after backfill.
				group := [...]int{2, 0, 7, 1, 4, 3, 6, 5}[i/256]
				ordinal := uint64(group*512 + (i%256)*2 + run)
				ts := epoch.Add(time.Duration(i/2) * time.Millisecond)
				line := fmt.Sprintf("%s\t ordinal=%d %s ", prefix, ordinal, strings.Repeat("é", i%31))
				runs[run] = append(runs[run], row(ts, ordinal, line))
			}
		}
		dir, _ := segmentFixture(t, runs)
		return dir, runs
	}
	firstDir, firstRows := fixture("original")
	secondDir, secondRows := fixture("replaced")
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(ctx, firstDir)
	requireOK(t, err)
	old, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, old.Close)
	_, err = cat.Replace(ctx, secondDir)
	requireOK(t, err)

	var scratch WatchScanScratch
	for _, tc := range []struct {
		name          string
		rows          [][]checkpoint.BlockRow
		useOld        bool
		q             Query
		from, through uint64
	}{
		{"contiguous", firstRows, true, all, 0, 4096},
		{"new capture", secondRows, false, all, 0, 4096},
		{"gaps", firstRows, true, all, 1, 1024},
		{"half open time and ordinals", secondRows, false, Query{Start: epoch.Add(128 * time.Millisecond), End: epoch.Add(400 * time.Millisecond)}, 2, 1023},
		{"empty", secondRows, false, all, 1023, 1023},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := old
			if !tc.useOld {
				var err error
				capture, err = cat.AcquireCurrent()
				requireOK(t, err)
				defer func() { requireOK(t, capture.Close()) }()
			}
			var want, got []checkpoint.BlockRow
			for _, run := range tc.rows {
				for _, r := range run {
					if r.Ordinal >= tc.from && r.Ordinal < tc.through && !r.Row.TS.Before(tc.q.Start) && r.Row.TS.Before(tc.q.End) {
						want = append(want, r)
					}
				}
			}
			work := store.NewQueryWork(ctx, 1<<24)
			requireOK(t, capture.ScanWatchDeltaWithScratch(ctx, tc.q, tc.from, tc.through, work, &scratch, func(r checkpoint.BlockRow) error {
				got = append(got, r)
				return nil
			}))
			if !slices.Equal(got, want) {
				t.Fatalf("scan returned %d rows, want %d exact rows in segment order", len(got), len(want))
			}
		})
	}
}

func TestWatchReplayScratchAfterInterruptedScan(t *testing.T) {
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{{row(epoch, 0, "first"), row(epoch, 1, "second")}})
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(t.Context(), dir)
	requireOK(t, err)
	capture, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, capture.Close)

	var scratch WatchScanScratch
	stop := errors.New("stop visiting")
	for _, tc := range []struct {
		name    string
		budget  uint64
		visit   error
		cancel  bool
		want    error
		visited int
	}{
		{"work", 1, nil, false, store.ErrQueryWorkExhausted, 0},
		{"visitor", 100, stop, false, stop, 1},
		{"canceled", 100, nil, true, context.Canceled, 0},
		{"retry", 100, nil, false, nil, 2},
	} {
		// Each failure and its retry share decoder and read-ahead buffers.
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			visited := 0
			err := capture.ScanWatchDeltaWithScratch(ctx, all, 0, 2, store.NewQueryWork(ctx, tc.budget), &scratch, func(checkpoint.BlockRow) error {
				visited++
				return tc.visit
			})
			if !errors.Is(err, tc.want) || visited != tc.visited {
				t.Fatalf("visited %d with error %v, want %d and %v", visited, err, tc.visited, tc.want)
			}
		})
	}
}
