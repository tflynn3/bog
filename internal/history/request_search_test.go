package history

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func denseRequestRows() []checkpoint.BlockRow {
	// Dense 2 MiB archive blocks can exceed the old 8,192-locator cap
	// even when many rows contain no request fields.
	rows := make([]checkpoint.BlockRow, 24000)
	for i := range rows {
		line := "kernel: peer connection timed out"
		if i%2 == 0 {
			line = fmt.Sprintf("service=api request_id=r-%d", i)
		}
		rows[i] = row(epoch, uint64(i), line)
	}
	return rows
}

func TestRequestSearchDenseCoverageThroughAppend(t *testing.T) {
	ctx := t.Context()
	baseEntries := liveRequestEntries.Load()
	rows := denseRequestRows()
	path, manifest := segmentFixture(t, [][]checkpoint.BlockRow{rows})
	var cat Catalog
	cleanup(t, cat.Close)
	gen, err := cat.Replace(ctx, path)
	requireOK(t, err)
	old, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, old.Close)
	index := old.gen.segments[0].requests
	if !index.covered || index.requestSegmentIndex == nil || len(index.entries) != len(rows)/2 {
		t.Fatal("startup left the dense segment uncovered")
	}
	coveredEntries := liveRequestEntries.Load()
	check := func(reader *Reader, id string, want ...checkpoint.BlockRow) RequestScanTiming {
		t.Helper()
		filter := ingest.RequestFilter{Service: "api", RequestID: id}
		var got []checkpoint.BlockRow
		var timing RequestScanTiming
		requireOK(t, reader.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(),
			store.NewQueryWork(ctx, 512), RequestScanOptions{Timing: &timing}, func(ord uint64, row store.Row) error {
				got = append(got, checkpoint.BlockRow{Ordinal: ord, Row: row})
				return nil
			}))
		if !slices.Equal(got, want) || timing.Uncovered != 0 {
			t.Fatalf("request %q got %v with timing %+v, want %v with full coverage", id, got, timing, want)
		}
		return timing
	}
	check(old, "r-23998", rows[23998])
	check(old, "missing")

	// Simulate other owners filling the budget except for a small new
	// segment. The predecessor remains available through its reader.
	entryPressure := maxLiveRequestEntries - coveredEntries - 64
	liveRequestEntries.Add(entryPressure)
	defer liveRequestEntries.Add(-entryPressure)

	added := row(epoch, uint64(len(rows)), "service=api request_id=r-0 stage=new")
	data, err := checkpoint.EncodeBlock([]checkpoint.BlockRow{added})
	requireOK(t, err)
	name := "bog-segment-00000000000000000000000000000001"
	manifest.Segments = append(manifest.Segments, segmentMeta{Name: name, Size: int64(len(data)), SHA256: hashText(data)})
	manifest.Advance = &checkpoint.Advance{
		Generation: hex.EncodeToString(gen.ID[:]), CoveredOffset: manifest.CoveredOffset, NextOrdinal: manifest.NextOrdinal,
	}
	manifest.NextOrdinal++
	manifest.CoveredOffset += 100
	load := func() (*generation, error) {
		dir, info, err := openDirectory(path)
		requireOK(t, err)
		next, err := loadAppendSuccessor(ctx, dir, info, manifest, GenerationID{}, validationOptions{search: true}, old.gen)
		if next == nil {
			err = errors.Join(err, dir.Close())
		}
		return next, err
	}
	if next, err := load(); next != nil || !errors.Is(err, ErrIntegrity) {
		t.Fatalf("append with missing segment returned %v", err)
	}
	if index.refs.Load() != 1 || liveRequestEntries.Load() != coveredEntries+entryPressure {
		t.Fatal("failed append changed predecessor references or charges")
	}

	writeFile(t, filepath.Join(path, name), data)
	next, err := load()
	requireOK(t, err)
	if next == nil {
		t.Fatal("append successor was not prepared")
	}
	lock, err := checkpoint.LockPublication(next.dir, false)
	if err != nil {
		next.releaseRequestIndexes()
		t.Fatal(errors.Join(err, next.dir.Close()))
	}
	_, err = next.registerPin(ctx)
	if err != nil {
		next.releaseRequestIndexes()
		t.Fatal(errors.Join(err, lock.Close(), next.dir.Close()))
	}
	next.refs.Store(1)
	fresh := &Reader{gen: next}
	cleanup(t, fresh.Close)
	requireOK(t, lock.Close())
	newIndex := next.segments[1].requests
	if inherited := next.segments[0].requests; !inherited.covered || inherited.requestSegmentIndex != index.requestSegmentIndex {
		t.Fatal("append did not inherit the verified request backing")
	}
	if !newIndex.covered || newIndex.requestSegmentIndex == nil || len(newIndex.entries) != 1 {
		t.Fatal("append left the new segment uncovered")
	}
	check(old, "r-0", rows[0])
	check(fresh, "r-0", rows[0], added)
	if timing := check(fresh, "r-23998", rows[23998]); timing.Decode != 0 {
		t.Fatalf("successor decoded a warmed row in its inherited segment: %+v", timing)
	}
	check(fresh, "missing")
	requireOK(t, cat.Close())
	requireOK(t, old.Close())
	if index.refs.Load() != 1 || liveRequestEntries.Load() != coveredEntries+entryPressure+int64(cap(newIndex.entries)) {
		t.Fatal("retiring the predecessor changed the successor's request backing charge")
	}
	check(fresh, "r-0", rows[0], added)
	requireOK(t, fresh.Close())
	if liveRequestEntries.Load() != baseEntries+entryPressure {
		t.Fatal("final release leaked request backing capacity")
	}
}

func BenchmarkRetainedDenseRequestSearch(b *testing.B) {
	ctx := b.Context()
	rows := denseRequestRows()
	dir, _ := segmentFixture(b, [][]checkpoint.BlockRow{rows})
	var cat Catalog
	cleanup(b, cat.Close)
	_, err := cat.Replace(ctx, dir)
	requireOK(b, err)
	reader, err := cat.AcquireCurrent()
	requireOK(b, err)
	cleanup(b, reader.Close)
	for _, tc := range []struct {
		name, id string
		hits     int
	}{
		{"early_hit", "r-0", 1},
		{"late_hit", "r-23998", 1},
		{"miss", "missing", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			filter := ingest.RequestFilter{Service: "api", RequestID: tc.id}
			key := filter.Key()
			end := epoch.Add(time.Second)
			b.ReportAllocs()
			for b.Loop() {
				hits := 0
				err := reader.ScanRequests(ctx, epoch, end, filter, key, nil, RequestScanOptions{}, func(_ uint64, _ store.Row) error {
					hits++
					return nil
				})
				if err != nil || hits != tc.hits {
					b.Fatalf("got %d hits, want %d, scan error %v", hits, tc.hits, err)
				}
			}
		})
	}
}

func TestRequestSearchCacheByteBound(t *testing.T) {
	var cache requestRowCache
	hot := requestRowKey{segment: 1, offset: 4, skip: 2}
	cold := requestRowKey{segment: 2, offset: 4, skip: 2}
	hotRow := cachedRequestRow{ordinal: 7, row: store.Row{TS: epoch, Line: "service=api request_id=hot"}}
	large := cachedRequestRow{row: store.Row{Line: strings.Repeat("x", maxCachedRequestLine)}}
	cache.put(cold, large)
	cache.put(hot, hotRow)
	for i := range 2 * requestRowCacheBytes / len(large.row.Line) {
		cache.put(requestRowKey{segment: 3, offset: uint32(i)}, large)
		if got, ok := cache.get(hot); !ok || got != hotRow {
			t.Fatalf("recent row = %+v, present=%t", got, ok)
		}
	}
	if _, ok := cache.get(cold); ok {
		t.Fatal("least recently used row survived byte pressure")
	}
	if cache.used > requestRowCacheBytes || cache.recent.Len() != len(cache.entries) {
		t.Fatalf("cache has %d charged bytes and %d entries", cache.used, len(cache.entries))
	}
}

func TestRequestSearchCacheConcurrentWarmup(t *testing.T) {
	ctx := t.Context()
	first := row(epoch, 0, "service=api request_id=trace first")
	second := row(epoch, 1, "service=api request_id=trace second")
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{{first}, {second}})
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(ctx, dir)
	requireOK(t, err)
	r, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, r.Close)
	filter := ingest.RequestFilter{Service: "api", RequestID: "trace"}
	var workers sync.WaitGroup
	start := make(chan struct{})
	for range 16 {
		workers.Go(func() {
			<-start
			var got []checkpoint.BlockRow
			err := r.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil, RequestScanOptions{},
				func(ordinal uint64, row store.Row) error {
					got = append(got, checkpoint.BlockRow{Ordinal: ordinal, Row: row})
					return nil
				})
			if err != nil || !slices.Equal(got, []checkpoint.BlockRow{first, second}) {
				t.Errorf("scan = %v, %v", got, err)
			}
		})
	}
	close(start)
	workers.Wait()
}

func TestRequestSearchSegmentCoverageAndPin(t *testing.T) {
	baseline := liveRequestEntries.Load()
	ctx := t.Context()
	early := epoch.Add(-time.Second)
	covered := []checkpoint.BlockRow{
		row(early, 0, "service=api request_id=id"),
		row(epoch, 2, "service=api request_id=id request_id=id"),
		row(epoch, 3, "service=api request_id=miss"),
		row(epoch.Add(time.Millisecond), 4, "service=api request_id=id "+strings.Repeat("long", 128)),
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
	if len(held.gen.segments[0].requests.entries) != 4 || !held.gen.segments[0].requests.covered ||
		held.gen.segments[1].requests.covered || held.gen.segments[1].requests.requestSegmentIndex != nil {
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
}

func TestRequestSearchMixesCachedAndDecodedRows(t *testing.T) {
	ctx := t.Context()
	baseline := liveRequestEntries.Load()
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
	if !index.covered || len(index.entries) != len(run) {
		t.Fatal("segment missing locator coverage")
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
	if !slices.Equal(seen, []uint64{0}) || timing.Decode <= 0 {
		t.Fatalf("cold scan saw %v with timing %+v", seen, timing)
	}
	seen, timing = nil, RequestScanTiming{}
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
	if liveRequestEntries.Load() != baseline {
		t.Fatal("request index capacity leaked after release")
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
			if !s.requests.covered || len(s.requests.entries) != 1 {
				t.Fatal("expected a candidate")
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
