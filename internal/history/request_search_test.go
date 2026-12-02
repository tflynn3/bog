package history

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestRequestSearchSegmentCoverageAndPin(t *testing.T) {
	baseline, cached := liveRequestEntries.Load(), liveCachedRequests.Load()
	ctx := t.Context()
	early := epoch.Add(-time.Second)
	covered := []checkpoint.BlockRow{
		row(early, 0, "service=api request_id=id"),
		row(epoch, 2, "service=api request_id=id request_id=id"),
		row(epoch, 3, "service=api request_id=miss"),
		row(epoch.Add(time.Millisecond), 4, "service=api request_id=id "+strings.Repeat("long", maxCachedRequestLine)),
	}
	uncovered := []checkpoint.BlockRow{
		row(epoch, 1, "service=a service=b service=c service=d service=e service=f service=g service=h service=api request_id=id"),
	}
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{covered, uncovered})
	replacement, _ := segmentFixture(t, [][]checkpoint.BlockRow{{row(epoch, 0, "service=api request_id=new")}})
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(ctx, dir)
	requireOK(t, err)
	held, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, held.Close)
	if len(held.gen.segments[0].requests.entries) != 4 || len(held.gen.segments[0].requests.cache) != 3 || !held.gen.segments[0].requests.covered ||
		held.gen.segments[1].requests.covered || held.gen.segments[1].requests.entries != nil {
		t.Fatal("unexpected indexed or uncovered segment metadata")
	}
	_, err = cat.Replace(ctx, replacement)
	requireOK(t, err)
	filter := ingest.RequestFilter{Service: "api", RequestID: "id"}
	scan := func(f ingest.RequestFilter, key uint64, want []uint64) {
		t.Helper()
		var got []uint64
		requireOK(t, held.ScanRequests(ctx, epoch, epoch.Add(time.Second), f, key, store.NewQueryWork(ctx, 4096), RequestScanOptions{},
			func(ord uint64, _ store.Row) error {
				got = append(got, ord)
				return nil
			}))
		if !slices.Equal(got, want) {
			t.Fatalf("candidate verification got ordinals %v, want %v", got, want)
		}
	}
	scan(filter, filter.Key(), []uint64{2, 4, 1})
	// Force a candidate hash hit for a different request to exercise raw verification.
	scan(ingest.RequestFilter{Service: "wrong", RequestID: "id"}, filter.Key(), nil)
	err = held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), store.NewQueryWork(ctx, 1), RequestScanOptions{},
		func(uint64, store.Row) error { return nil })
	if !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("work budget returned %v", err)
	}
	// A selected candidate must fail closed if its immutable source changes.
	name := filepath.Join(dir, held.gen.segments[0].name)
	requireOK(t, os.Truncate(name, 0))
	err = held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil, RequestScanOptions{},
		func(uint64, store.Row) error { return nil })
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("changed source returned %v", err)
	}
	requireOK(t, held.Close())
	requireOK(t, cat.Close())
	if got := liveRequestEntries.Load(); got != baseline {
		t.Fatalf("live request entries = %d, baseline %d", got, baseline)
	}
	if got := liveCachedRequests.Load(); got != cached {
		t.Fatalf("live request cache slots = %d, baseline %d", got, cached)
	}
}

func TestRequestSearchCacheSurvivesLocatorGrowth(t *testing.T) {
	ctx := t.Context()
	baseline, cached := liveRequestEntries.Load(), liveCachedRequests.Load()
	first := row(epoch, 0, "service=api request_id=trace early")
	body := strings.Repeat("z", maxCachedRequestLine)
	run := []checkpoint.BlockRow{first, row(epoch, 1, "service=api request_id=trace "+body)}
	for i := range 96 {
		run = append(run, row(epoch, uint64(i+2), fmt.Sprintf("service=api request_id=other%d %s", i, body)))
	}
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{run})
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(ctx, dir)
	requireOK(t, err)
	held, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, held.Close)

	index := &held.gen.segments[0].requests
	if !index.covered || len(index.cache) != 1 || index.cache[0].row != first.Row {
		t.Fatalf("short row missing after locator growth: %+v", index.cache)
	}
	filter := ingest.RequestFilter{Service: "api", RequestID: "trace"}
	var timing RequestScanTiming
	var seen []uint64
	opts := RequestScanOptions{
		Timing: &timing,
		CanWin: func(ts time.Time, ordinal uint64) bool {
			return len(seen) == 0 || (Position{Time: ts, Ordinal: ordinal}).less(Position{Time: epoch, Ordinal: seen[0]})
		},
	}
	visit := func(ord uint64, hit store.Row) error {
		if hit != run[ord].Row {
			t.Fatalf("row %d = %v, want %v", ord, hit, run[ord].Row)
		}
		seen = append(seen, ord)
		return nil
	}
	requireOK(t, held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil, opts, visit))
	if !slices.Equal(seen, []uint64{0}) || timing != (RequestScanTiming{}) {
		t.Fatalf("cached limited scan saw %v with timing %+v", seen, timing)
	}
	seen = nil
	opts.CanWin = nil
	requireOK(t, held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil, opts, visit))
	if !slices.Equal(seen, []uint64{0, 1}) || timing.Decode <= 0 || timing.Uncovered != 0 {
		t.Fatalf("mixed cached and decoded scan saw %v with timing %+v", seen, timing)
	}
	// The cache's identity check cannot authorize opening a different file
	// when a later candidate needs a decode.
	name := filepath.Join(dir, held.gen.segments[0].name)
	data, err := os.ReadFile(name)
	requireOK(t, err)
	err = held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil, opts, func(ord uint64, _ store.Row) error {
		if ord != 0 {
			t.Fatal("returned an uncached row from a changed source")
		}
		requireOK(t, os.Rename(name, name+".old"))
		writeFile(t, name, data)
		return nil
	})
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("changed source during mixed scan returned %v", err)
	}
	requireOK(t, held.Close())
	requireOK(t, cat.Close())
	if liveRequestEntries.Load() != baseline || liveCachedRequests.Load() != cached {
		t.Fatal("request index or cache capacity leaked after release")
	}
}

func TestRequestSearchRejectsChangedCachedSource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, name string)
	}{
		{"missing", func(t *testing.T, name string) {
			requireOK(t, os.Remove(name))
		}},
		{"new inode with identical bytes", func(t *testing.T, name string) {
			data, err := os.ReadFile(name)
			requireOK(t, err)
			requireOK(t, os.Rename(name, name+".old"))
			requireOK(t, os.WriteFile(name, data, 0600))
		}},
		{"symlink to original inode", func(t *testing.T, name string) {
			requireOK(t, os.Rename(name, name+".old"))
			requireOK(t, os.Symlink(filepath.Base(name)+".old", name))
		}},
		{"additional hard link", func(t *testing.T, name string) {
			requireOK(t, os.Link(name, name+".link"))
		}},
		{"unsafe permissions", func(t *testing.T, name string) {
			requireOK(t, os.Chmod(name, 0660))
		}},
		{"same size and modification time", func(t *testing.T, name string) {
			info, err := os.Stat(name)
			requireOK(t, err)
			data, err := os.ReadFile(name)
			requireOK(t, err)
			data[len(data)-1] ^= 1
			requireOK(t, os.WriteFile(name, data, info.Mode().Perm()))
			// A write on the same filesystem clock tick can keep ctime
			// unchanged. Exercise ctime independently of size and mtime.
			deadline := time.Now().Add(time.Second)
			for {
				requireOK(t, os.Chtimes(name, info.ModTime(), info.ModTime()))
				current, err := os.Stat(name)
				requireOK(t, err)
				if changeTime(current.Sys().(*syscall.Stat_t)) != changeTime(info.Sys().(*syscall.Stat_t)) {
					break
				}
				if !time.Now().Before(deadline) {
					t.Fatal("filesystem did not advance change time")
				}
				time.Sleep(time.Millisecond)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			want := row(epoch, 0, "service=api request_id=cached")
			dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{{want}})
			var cat Catalog
			cleanup(t, cat.Close)
			_, err := cat.Replace(ctx, dir)
			requireOK(t, err)
			r, err := cat.AcquireCurrent()
			requireOK(t, err)
			cleanup(t, r.Close)
			s := &r.gen.segments[0]
			if !s.requests.covered || len(s.requests.cache) != 1 {
				t.Fatal("expected a cached match")
			}
			filter := ingest.RequestFilter{Service: "api", RequestID: "cached"}
			scan := func(visit func(uint64, store.Row) error) error {
				return r.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil, RequestScanOptions{}, visit)
			}
			visited := false
			requireOK(t, scan(func(ordinal uint64, got store.Row) error {
				if ordinal != want.Ordinal || got != want.Row || visited {
					t.Fatalf("unexpected cached result %d %+v", ordinal, got)
				}
				visited = true
				return nil
			}))
			if !visited {
				t.Fatal("expected one cached result")
			}

			tc.change(t, filepath.Join(dir, s.name))
			err = scan(func(uint64, store.Row) error {
				t.Fatal("returned a cached row from a changed source")
				return nil
			})
			if !errors.Is(err, ErrIntegrity) {
				t.Fatalf("changed source returned %v, want ErrIntegrity", err)
			}
		})
	}
}
