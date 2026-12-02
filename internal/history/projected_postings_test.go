package history

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestSelectiveProjectionReusesLocatorPrefix(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
		dense bool
	}{
		{name: "explicit keys", count: projectedPageRows + 47},
		{name: "dense keys", count: denseEventRows + 47, dense: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testSelectiveProjection(t, tc.count, tc.dense)
		})
	}
}

func testSelectiveProjection(t *testing.T, count int, dense bool) {
	t.Helper()
	ctx := t.Context()
	stamp := func(i int) time.Time { return epoch.Add(time.Duration(i) * time.Millisecond) }
	rows := make([]checkpoint.BlockRow, count)
	for i := range rows {
		path, status := "/Mixed", 200
		if i%2 == 0 {
			path, status = "/mixed", 404
		}
		line := fmt.Sprintf(`192.0.2.1 - - [02/Jan/2026:00:00:01 +0000] "GET %s?id=%d HTTP/1.1" %d 1`, path, i, status)
		rows[i] = row(stamp(i), uint64(i), line)
	}
	dir, manifest := segmentFixture(t, [][]checkpoint.BlockRow{rows})
	catalog := NewEventCatalog(nil)
	cleanup(t, catalog.Close)
	_, err := catalog.Replace(ctx, dir)
	requireOK(t, err)
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)
	index := reader.gen.segments[0].events.projection
	if index.dense != dense || len(index.pages) < 2 {
		t.Fatalf("fixture produced dense=%t with %d pages", index.dense, len(index.pages))
	}

	var scratch EventCandidateScratch
	defer scratch.Close()
	filter := ingest.EventFilter{ClassUID: ingest.HTTPActivity, Path: "/Mixed", Code: 200}
	query := func(first, last int, work *store.QueryWork, byTime bool, want ...uint64) error {
		t.Helper()
		scratch.locatorIndex = nil // Start a new scan with the cached page.
		var got []uint64
		err := reader.EventQueryRuns(ctx, stamp(first), stamp(last), filter.IndexKey(), filter, work, &scratch, func(run ingest.EventRun) error {
			if (run.SeekKey == nil) != byTime {
				t.Fatalf("window [%d,%d) used time pruning=%t, want %t", first, last, run.SeekKey == nil, byTime)
			}
			cursor, err := run.Candidates(ctx, filter.IndexKey(), stamp(first), stamp(last), work)
			if err != nil {
				return err
			}
			for {
				post, ok, err := cursor.Next()
				if err != nil || !ok {
					return err
				}
				event, err := run.Project(post, work)
				if err != nil {
					return err
				}
				raw, err := run.Load(post, work)
				if err != nil {
					return err
				}
				if !filter.Matches(event.Event) || raw != rows[post.Ordinal].Row {
					t.Fatalf("row %d = %+v, %+v", post.Ordinal, event, raw)
				}
				got = append(got, post.Ordinal)
			}
		})
		if err == nil && !slices.Equal(got, want) {
			t.Fatalf("window [%d,%d) returned %v, want %v", first, last, got, want)
		}
		return err
	}

	requireOK(t, query(350, 352, nil, true, 351))
	if scratch.located < 352 {
		t.Fatalf("only %d projection states cached", scratch.located)
	}
	requireOK(t, query(352, 353, nil, true))
	requireOK(t, query(19, 22, nil, true, 19, 21))
	requireOK(t, query(19, 28, nil, false, 19, 21, 23, 25, 27))
	requireOK(t, query(511, 514, nil, false, 511, 513))
	filter.Code = 404
	requireOK(t, query(19, 22, nil, true))
	filter.Code = 200
	if err := query(349, 350, store.NewQueryWork(ctx, 10), true, 349); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("warm lookup with insufficient work = %v", err)
	}

	// A warm page must still use the sidecar belonging to this pin.
	requireOK(t, query(349, 350, nil, true, 349))
	sidecar := filepath.Join(dir, manifest.Segments[0].Name+eventIndexSuffix)
	retired := sidecar + ".hidden"
	requireOK(t, os.Rename(sidecar, retired))
	if err := query(349, 350, nil, true, 349); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("warm lookup with missing sidecar = %v", err)
	}
	data, err := os.ReadFile(retired)
	requireOK(t, err)
	requireOK(t, os.WriteFile(sidecar, data, 0600))
	if err := query(349, 350, nil, true, 349); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("warm lookup with substituted sidecar = %v", err)
	}
}
