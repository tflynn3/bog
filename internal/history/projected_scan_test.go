package history

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestVisitProjectedEventsChargesEachPageOnce(t *testing.T) {
	const rowsPerRun = projectedPageRows + 17
	const ip = "192.0.2.1"
	runs := make([][]checkpoint.BlockRow, 2)
	want := make(map[string]time.Time, rowsPerRun*len(runs))
	for run := range runs {
		for i := range rowsPerRun {
			ts := epoch.Add(time.Duration(2*i+run) * time.Nanosecond)
			user := fmt.Sprintf("u%d-%03d", run, i)
			line := "Jan 2 00:00:00 app sshd[1]: Failed password for " + user + " from " + ip + " port 4242 ssh2"
			runs[run] = append(runs[run], row(ts, uint64(run*rowsPerRun+i), line))
			want[user] = ts
		}
	}
	dir, manifest := segmentFixture(t, runs)
	cat := NewEventCatalog(nil)
	cleanup(t, cat.Close)
	ctx := t.Context()
	_, err := cat.Replace(ctx, dir)
	requireOK(t, err)
	reader, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)

	// The per-page charge accounts for both compressed and decoded bytes.
	// Every record costs one unit plus one each for its short user and IP.
	units := uint64(3 * len(want))
	for i := range reader.gen.segments {
		pages := reader.gen.segments[i].events.projection.pages
		if len(pages) < 2 {
			t.Fatalf("fixture segment has %d pages", len(pages))
		}
		units += 1 + uint64(bits.Len(uint(len(pages))))
		for _, page := range pages {
			units += 1 + uint64(page.encoded+page.size+15)/16
		}
	}
	for _, s := range manifest.Segments {
		name := filepath.Join(dir, s.Name)
		requireOK(t, os.Rename(name, name+".hidden"))
		t.Cleanup(func() { requireOK(t, os.Rename(name+".hidden", name)) })
	}
	filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, Status: 2}}
	end := epoch.Add(2 * rowsPerRun * time.Nanosecond)
	work := store.NewQueryWork(ctx, units)
	requireOK(t, reader.VisitProjectedEvents(ctx, epoch, end, filter, work, func(ts time.Time, event ingest.OCSFEvent) error {
		if ts != want[event.User] || event.SourceIP != ip || !filter.Matches(event) {
			t.Fatalf("unexpected projection at %s: %+v", ts, event)
		}
		delete(want, event.User)
		return nil
	}))
	if len(want) != 0 || !errors.Is(work.Charge(1), store.ErrQueryWorkExhausted) {
		t.Fatalf("scan left %d rows or unused work after %d units", len(want), units)
	}
	t.Logf("single pass used %d units across %d segments", units, len(runs))

	work = store.NewQueryWork(ctx, units-1)
	if err := reader.VisitProjectedEvents(ctx, epoch, end, filter, work, func(time.Time, ingest.OCSFEvent) error {
		return nil
	}); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("underfunded sidecar scan = %v", err)
	}
}
