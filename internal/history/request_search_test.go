package history

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
		requireOK(t, held.ScanRequests(ctx, epoch, epoch.Add(time.Second), f, key, store.NewQueryWork(ctx, 4096),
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
	err = held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), store.NewQueryWork(ctx, 1),
		func(uint64, store.Row) error { return nil })
	if !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("work budget returned %v", err)
	}
	// A selected candidate must fail closed if its immutable source changes.
	name := filepath.Join(dir, held.gen.segments[0].name)
	requireOK(t, os.Truncate(name, 0))
	err = held.ScanRequests(ctx, epoch, epoch.Add(time.Second), filter, filter.Key(), nil,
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
