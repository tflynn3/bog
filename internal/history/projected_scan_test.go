package history

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestEventCandidateScanBytesReusesScratchAcrossSegments(t *testing.T) {
	const segments = 16
	runs := make([][]checkpoint.BlockRow, segments+1)
	for i := range segments {
		// These small blocks use legacy postings and have the same peak
		// scratch requirement even when their time ranges all overlap.
		runs[i] = []checkpoint.BlockRow{row(epoch, uint64(i), "Jan 2 00:00:00 app sshd[1]: Failed password for alice from 192.0.2.1 port 42 ssh2")}
	}
	later := epoch.Add(time.Second)
	runs[segments] = []checkpoint.BlockRow{row(later, segments, "Jan 2 00:00:01 app sshd[1]: Failed password for "+
		strings.Repeat("a", 8192)+" from 192.0.2.1 port 42 ssh2")}

	bound := func(runs [][]checkpoint.BlockRow, end time.Time, keepRuns bool) uint64 {
		t.Helper()
		dir, _ := segmentFixture(t, runs)
		cat := NewEventCatalog(nil)
		cleanup(t, cat.Close)
		_, err := cat.Replace(t.Context(), dir)
		requireOK(t, err)
		reader, err := cat.AcquireCurrent()
		requireOK(t, err)
		cleanup(t, reader.Close)
		got := reader.EventCandidateScanBytes(epoch, end, keepRuns)
		if live := cat.EventCandidateScanBytes(epoch, end, keepRuns); live != got {
			t.Fatalf("catalog bound = %d, pinned bound = %d", live, got)
		}
		return got
	}
	one := bound(runs[:1], later, false)
	if many := bound(runs, later, false); many != one {
		t.Fatalf("limited scan bound grew from %d to %d with identical overlapping blocks", one, many)
	}
	if all := bound(runs, later, true); all <= one {
		t.Fatalf("exhaustive ordered merge bound = %d, want more than serial scratch %d", all, one)
	}
	if large := bound(runs, later.Add(time.Nanosecond), false); large <= one {
		t.Fatalf("including the large row reserved %d bytes, want more than %d", large, one)
	}
}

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
