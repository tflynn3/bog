package history

import (
	"context"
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

func TestClassPostingSeekAcrossPageBoundaries(t *testing.T) {
	reader, rows := classPostingFixture(t)
	for _, window := range []struct {
		name       string
		start, end int
		second     bool
	}{
		{name: "segment start", start: 0, end: 6},
		{name: "tied projection boundary", start: 170, end: 174},
		{name: "interior posting pages", start: 512, end: 700},
		{name: "last partial posting page", start: 1310, end: 1350},
		{name: "after last class posting", start: 1340, end: 1360},
		{name: "second class", start: 512, end: 700, second: true},
	} {
		t.Run(window.name, func(t *testing.T) {
			t.Parallel()
			class := ingest.Authentication
			if window.second {
				class = ingest.ProcessActivity
			}
			filter := ingest.EventFilter{ClassUID: class}
			start, end := classPostingTime(window.start), classPostingTime(window.end)
			var want []store.Row
			for _, entry := range rows {
				row := entry.Row
				if row.TS.Before(start) || !row.TS.Before(end) {
					continue
				}
				if e, ok := ingest.ProjectEvent(row.Line); ok && filter.Matches(e.Event) {
					want = append(want, row)
				}
			}
			var scratch EventCandidateScratch
			defer scratch.Close()
			ctx := t.Context()
			work := store.NewQueryWork(ctx, 8<<20)
			var got []store.Row
			requireOK(t, readClassPostings(ctx, reader, start, end, filter, work, &scratch, func(row store.Row, event ingest.OCSFEvent) {
				e, ok := ingest.ProjectEvent(row.Line)
				if !ok || event != e {
					t.Fatalf("projection = %+v for %q, want %+v", event, row.Line, e)
				}
				got = append(got, row)
			}))
			if !slices.Equal(got, want) {
				t.Fatalf("read %d ordered rows, want %d", len(got), len(want))
			}
			if scratch.postDirectory.index == nil || scratch.locatorDirectory.index == nil {
				t.Fatal("fixture did not use the on-disk projection directory")
			}
		})
	}
}

func BenchmarkClassPostingWindow(b *testing.B) {
	reader, _ := classPostingFixture(b)
	ctx := b.Context()
	var scratch EventCandidateScratch
	defer scratch.Close()
	filter := ingest.EventFilter{ClassUID: ingest.Authentication}
	start, end := classPostingTime(512), classPostingTime(845)
	b.ReportAllocs()
	for b.Loop() {
		scratch.postIndex, scratch.locatorIndex = nil, nil
		scratch.postDirectory.index, scratch.locatorDirectory.index = nil, nil
		scratch.raw.release()
		work := store.NewQueryWork(ctx, 8<<20)
		n := 0
		requireOK(b, readClassPostings(ctx, reader, start, end, filter, work, &scratch, func(store.Row, ingest.OCSFEvent) { n++ }))
		if n != 500 {
			b.Fatalf("got %d matches, want 500", n)
		}
	}
}

func classPostingTime(ms int) time.Time {
	return epoch.Add(time.Duration(ms) * time.Millisecond)
}

func classPostingFixture(t testing.TB) (*Reader, []checkpoint.BlockRow) {
	t.Helper()
	rows := make([]checkpoint.BlockRow, 4200)
	for i := range rows {
		line := fmt.Sprintf(`type=USER_CMD msg=audit(9.1:%d): auid=42 cmd="id %d" addr=2001:0DB8::7 res=success`, i, i)
		if i < 4000 && i%2 == 0 {
			line = fmt.Sprintf("Jan  2 00:00:01 edge sshd[%d]: Accepted password for u%d from 2001:0DB8::8 port 22 ssh2", i, i)
		}
		rows[i] = row(classPostingTime(i/3), uint64(i), line)
	}
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{rows})
	catalog := NewEventCatalog(nil)
	t.Cleanup(func() { requireOK(t, catalog.Close()) })
	_, err := catalog.Replace(t.Context(), dir)
	requireOK(t, err)
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	t.Cleanup(func() { requireOK(t, reader.Close()) })
	s := &reader.gen.segments[0]
	if !s.events.projection.dense {
		t.Fatal("expected dense postings")
	}
	requireOK(t, s.events.projection.persistDirectory(t.Context(), s, nil))
	return reader, rows
}

func readClassPostings(ctx context.Context, reader *Reader, start, end time.Time, filter ingest.EventFilter,
	work *store.QueryWork, scratch *EventCandidateScratch, visit func(store.Row, ingest.OCSFEvent),
) error {
	key := filter.IndexKey()
	return reader.EventQueryRuns(ctx, start, end, key, filter, work, scratch, func(run ingest.EventRun) error {
		cursor, err := run.Candidates(ctx, key, start, end, work)
		if err != nil {
			return err
		}
		for {
			p, ok, err := cursor.Next()
			if err != nil || !ok {
				return err
			}
			event, err := run.Project(p, work)
			if err != nil {
				return err
			}
			row, err := run.Load(p, work)
			if err != nil {
				return err
			}
			visit(row, event)
		}
	})
}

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
