//go:build linux

package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestVolumeTimelinePositions(t *testing.T) {
	a, b := privateDataDir(t), privateDataDir(t)
	stamp := eventEpoch.Add(time.Second)
	aRows := []store.Row{
		{TS: stamp, Line: "A tie"},
		{TS: stamp.Add(-time.Nanosecond), Line: "A previous"},
	}
	bRows := []store.Row{
		{TS: stamp, Line: "B tie"},
		{TS: stamp.Add(-time.Nanosecond), Line: "B previous"},
	}
	original, err := openRetained(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(appendUpgradeBatch(original.Append, volumePayload(t, aRows...)), closeStartupStorage(original)); err != nil {
		t.Fatal(err)
	}
	owner, err := openExpandedStorage(t.Context(), a, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := owner.close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	if err := appendUpgradeBatch(owner.active.Append, volumePayload(t, bRows...)); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	work := store.NewQueryWork(ctx, 1<<20)
	q := httpapi.PageFilter{Start: eventEpoch, End: stamp.Add(time.Second)}
	page, err := owner.source.Page(ctx, httpapi.PageRequest{Filter: q, Limit: 1, Snapshot: true}, work)
	if err != nil || page.Capture == "" || !page.More {
		t.Fatalf("pin raw snapshot = %+v, %v", page, err)
	}
	defer func() {
		if err := owner.source.Release(page.Capture); err != nil {
			t.Error(err)
		}
	}()
	c, err := owner.source.OpenTimelineWatch(ctx, work)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}()
	if c.NextOrdinal() != 4 {
		t.Fatalf("combined boundary = %d, want 4", c.NextOrdinal())
	}
	if err := appendUpgradeBatch(owner.active.Append, volumePayload(t, store.Row{TS: stamp, Line: "later active append"})); err != nil {
		t.Fatal(err)
	}
	if err := owner.active.compact(ctx, compactionJob{cutoff: 3}); err != nil {
		t.Fatal(err)
	}
	status, _, err := owner.active.observeCompaction(httptest.NewRequest(http.MethodGet, "/", nil), "status", 3)
	if err != nil || status.Metrics.Retired != 1 {
		t.Fatalf("active compaction with pinned snapshot = %+v, %v", status, err)
	}
	if err := owner.source.Release(page.Capture); err != nil {
		t.Fatal(err)
	}
	if got := owner.active.budget.Usage().InUse[checkpoint.LiveCaptures]; got != 2 {
		t.Fatalf("readers after raw retirement = %d, want the two Watch readers", got)
	}

	want := []httpapi.TimelineWatchRow{
		watchSourceRow(1, aRows[1]),
		watchSourceRow(3, bRows[1]),
		watchSourceRow(0, aRows[0]),
		watchSourceRow(2, bRows[0]),
	}
	var got []httpapi.TimelineWatchRow
	visit := func(row httpapi.TimelineWatchRow) error {
		got = append(got, row)
		return nil
	}
	if err := c.Baseline(ctx, q, work, visit); err != nil || !slices.Equal(got, want) {
		t.Fatalf("baseline = %+v, %v, want %+v", got, err, want)
	}
	got = nil
	if next, err := c.Delta(ctx, q, 1, 4, 2, work, visit); err != nil || next != 3 || !slices.Equal(got, []httpapi.TimelineWatchRow{want[0], want[3]}) {
		t.Fatalf("delta = %+v, next = %d, error = %v", got, next, err)
	}
	for i, anchor := range want {
		n, err := c.Neighbors(ctx, q, 4, anchor.Position, work)
		if err != nil || n.HasPrevious != (i > 0) || n.HasNext != (i < len(want)-1) ||
			n.HasPrevious && n.Previous != want[i-1] || n.HasNext && n.Next != want[i+1] {
			t.Fatalf("neighbors for %+v = %+v, %v", anchor, n, err)
		}
	}
}

func TestVolumeFollowerProgressMovesWithWrites(t *testing.T) {
	a, b := privateDataDir(t), privateDataDir(t)
	path := filepath.Join(t.TempDir(), "application.log")
	const old = "2026-01-02T00:00:01Z old\n"
	const added = "2026-01-02T00:00:02Z added\n"
	if err := os.WriteFile(path, []byte(old+added), 0600); err != nil {
		t.Fatal(err)
	}
	original, err := openRetained(a)
	if err != nil {
		t.Fatal(err)
	}
	err = func() error {
		source, err := openFollowFile(path, a)
		if err != nil {
			return err
		}
		source.position.Offset = int64(len(old))
		row := store.Row{TS: eventEpoch.Add(time.Second), Line: old[:len(old)-1]}
		return errors.Join(appendUpgradeBatch(original.Append, volumePayload(t, row)),
			writeFollowPosition(source.statePath, source.position), source.file.Close())
	}()
	if err := errors.Join(err, closeStartupStorage(original)); err != nil {
		t.Fatal(err)
	}
	cfg := config{dir: a, additionalDir: b, follow: &followFlags{path}}
	run := func(t *testing.T, expectedOffset int64, commit bool) {
		t.Helper()
		owner, err := openServingStorage(t.Context(), cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := owner.close(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		followers, err := owner.prepareFollowers(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := followers.close(); err != nil {
				t.Error(err)
			}
		}()
		worker := followers.workers[0].(*fileFollower)
		if worker.source.position.Offset != expectedOffset {
			t.Fatalf("source start = %d, want %d", worker.source.position.Offset, expectedOffset)
		}
		if commit {
			followers.start()
			defer func() {
				followers.stop()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := errors.Join(followers.wait(ctx), followers.workerError()); err != nil {
					t.Error(err)
				}
			}()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			for {
				n, err := retainedNextOrdinal(ctx, owner.active)
				if err != nil {
					t.Fatal(err)
				}
				if n == 1 {
					break
				}
				select {
				case <-followers.failed:
					t.Fatal(followers.workerError())
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-ticker.C:
				}
			}
		}
		if n, err := retainedNextOrdinal(t.Context(), owner.original); err != nil || n != 1 {
			t.Fatalf("historical append boundary = %d, %v", n, err)
		}
		if n, err := retainedNextOrdinal(t.Context(), owner.active); err != nil || n != 1 {
			t.Fatalf("active append boundary = %d, %v", n, err)
		}
	}
	t.Run("inherit original checkpoint", func(t *testing.T) { run(t, int64(len(old)), true) })
	t.Run("resume active checkpoint", func(t *testing.T) { run(t, int64(len(old+added)), false) })
}
