package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestReclaimCheckpointSidecarsAndRetry(t *testing.T) {
	ctx := t.Context()
	dir := privateDataDir(t)
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	advance := func(i int) {
		t.Helper()
		rows := []store.Row{eventTestRow(i, "/reclaim")}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
		previous := s.progress
		requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(i + 1)}))
		if !drained(previous) || drained(s.progress) {
			t.Fatal("durable selection did not notify capacity waiters")
		}
	}
	checkFiles := func(exist bool, names ...string) {
		t.Helper()
		for _, name := range names {
			_, err := s.root.Stat(name)
			if exist && err != nil || !exist && !errors.Is(err, os.ErrNotExist) {
				t.Errorf("stat %s: %v (want present=%t)", name, err, exist)
			}
		}
	}
	advance(0)
	segment := selectedCheckpointManifest(t, s).Segments[0].Name
	projector, err := ingest.CompileEventMappings([]byte(shippedMappings))
	requireCheckpointOK(t, err)
	view, err := s.pin(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, view.close()) })
	mapping, err := view.reader.BuildEventMapping(ctx, s.root, s.budget, projector)
	requireCheckpointOK(t, err)
	_, release := s.catalog.InstallMapping(mapping)
	requireCheckpointOK(t, errors.Join(release(), view.close()))
	caches, err := filepath.Glob(filepath.Join(dir, ".bog-mapping-events-*"))
	requireCheckpointOK(t, err)
	if len(caches) != 1 {
		t.Fatalf("mapping caches = %v, want one", caches)
	}
	cache := filepath.Base(caches[0])
	advance(1)
	pin, err := s.pin(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, pin.close()) })
	advance(2)
	suffix := []store.Row{eventTestRow(3, "/uncovered")}
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, suffix), suffix))
	if len(s.retired) != 3 {
		t.Fatalf("retired generations = %d, want three", len(s.retired))
	}
	ordinary, eligible, pinned := s.retired[0], s.retired[1], s.retired[2]
	orphan := "bog-segment-" + strings.Repeat("0", 32)
	defaultOrphan, mappedOrphan := orphan+".events", filepath.Join(cache, orphan+".projected")
	blockedPrune := filepath.Join(cache, orphan+".events")
	for _, name := range []string{defaultOrphan, mappedOrphan} {
		requireCheckpointOK(t, os.WriteFile(filepath.Join(dir, name), []byte("orphan sidecar"), 0600))
	}
	requireCheckpointOK(t, s.root.Mkdir(blockedPrune, 0700))
	if err := s.reclaim(ctx); !errors.Is(err, history.ErrIntegrity) || !strings.Contains(err.Error(), filepath.Base(blockedPrune)) {
		t.Fatalf("reclaim with invalid mapped sidecar: %v", err)
	}
	if len(s.retired) != 3 || s.checkpointStatus().OrdinaryWALRetired {
		t.Fatalf("sidecar failure changed retirement accounting: retired=%d status=%+v", len(s.retired), s.checkpointStatus())
	}
	checkFiles(false, defaultOrphan)
	checkFiles(true, ordinary.tail.Name, "bog.commit", eligible.tail.Name, eligible.manifest, pinned.tail.Name, pinned.manifest)
	requireCheckpointOK(t, s.root.Remove(blockedPrune))

	// Interrupt per-entry cleanup after the ordinary WAL has retired and
	// the next WAL has been unlinked, but before its manifest can be removed.
	savedManifest := eligible.manifest + ".saved"
	requireCheckpointOK(t, s.root.Rename(eligible.manifest, savedManifest))
	requireCheckpointOK(t, s.root.Mkdir(eligible.manifest, 0700))
	err = s.reclaim(ctx)
	requireCheckpointOK(t, errors.Join(s.root.Remove(eligible.manifest), s.root.Rename(savedManifest, eligible.manifest)))
	if err == nil || !strings.Contains(err.Error(), eligible.manifest) || len(s.retired) != 2 || !s.checkpointStatus().OrdinaryWALRetired {
		t.Fatalf("partial retirement: err=%v retired=%d status=%+v", err, len(s.retired), s.checkpointStatus())
	}
	checkFiles(false, mappedOrphan, ordinary.tail.Name, "bog.commit", eligible.tail.Name)
	requireCheckpointOK(t, s.reclaim(ctx))
	if len(s.retired) != 1 || s.retired[0] != pinned {
		t.Fatalf("retired entries after retry = %+v, want only pinned predecessor", s.retired)
	}
	checkFiles(false, eligible.manifest)
	checkFiles(true, pinned.tail.Name, pinned.manifest, segment+".events", filepath.Join(cache, segment+".events"))
	requireCheckpointOK(t, pin.close())
	requireCheckpointOK(t, s.reclaim(ctx))
	if len(s.retired) != 0 || s.checkpointStatus().Rows != 3 {
		t.Fatalf("final retirement: retired=%d status=%+v", len(s.retired), s.checkpointStatus())
	}
	authority, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if authority.NextOrdinal != 3 || authority.CommittedOrdinal != 4 {
		t.Fatalf("final authority selected %d and committed %d rows, want 3 and 4", authority.NextOrdinal, authority.CommittedOrdinal)
	}
	checkFiles(false, pinned.tail.Name, pinned.manifest)
	checkFiles(true, s.manifest, segment+".events", filepath.Join(cache, segment+".events"))
}

func TestActiveCheckpointBytes(t *testing.T) {
	for _, tc := range []struct {
		name             string
		suffix, physical int64
		frames           int
		since, cooldown  time.Duration
		want             int64
	}{
		{"small tail", 512 << 10, 512 << 10, 1, maintenanceActiveInterval, 0, 512 << 10},
		{"active burst", 16 << 20, 16 << 20, 120, maintenanceActiveInterval, 0, 1 << 20},
		{"growing backlog", 64 << 20, 64 << 20, 460, maintenanceActiveInterval, 0, 2 << 20},
		{"paced between advances", 64 << 20, 64 << 20, 460, maintenanceActiveInterval - time.Nanosecond, 0, 0},
		{"expensive previous advance", 64 << 20, 64 << 20, 460, maintenanceActiveInterval, 200 * time.Millisecond, 0},
		{"expensive advance cooldown elapsed", 64 << 20, 64 << 20, 460, 200 * time.Millisecond, 200 * time.Millisecond, 2 << 20},
		{"growth cannot extend cooldown", 96 << 20, 96 << 20, 690, maintenanceActiveInterval, 0, 2 << 20},
		{"exact active reread limit", maintenanceActiveSuffixLimit + 2<<20, 98 << 20, 700, maintenanceActiveInterval, 0, 2 << 20},
		{"above active reread limit", maintenanceActiveSuffixLimit + 2<<20 + 1, 99 << 20, 700, time.Second, 0, 0},
		{"avoid rereading a large suffix before rebase", 256 << 20, 256 << 20, 1850, 2 * time.Second, 0, 0},
		{"rebase with short covered prefix", 256 << 20, wal.TailRebaseBytes, 1850, 0, time.Second, 64 << 20},
		{"rebase with long covered prefix", 140 << 20, wal.TailRebaseBytes, 1050, 0, time.Second, 2 << 20},
		{"frame pressure bypasses pacing", 16 << 20, 16 << 20, wal.MaxLiveFrames * 3 / 4, 0, time.Second, 16 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := activeCheckpointBytes(tc.suffix, tc.physical, tc.frames, tc.since, tc.cooldown, false); got != tc.want {
				t.Fatalf("active cutoff bytes = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestUnorderedActiveCheckpointBytes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		suffix  int64
		elapsed time.Duration
		want    int64
	}{
		{"modest backlog", 5 << 20, maintenanceActiveInterval, unorderedCheckpointBytes},
		{"bounded advance", 24 << 20, maintenanceActiveInterval, unorderedCheckpointBytes},
		{"paced between advances", 24 << 20, maintenanceActiveInterval - time.Nanosecond, 0},
		{"advance enough to bound reread", maintenanceUnorderedSuffixLimit + checkpointBytes + 1, time.Second, checkpointBytes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := activeCheckpointBytes(tc.suffix, tc.suffix, 100, tc.elapsed, 0, true); got != tc.want {
				t.Fatalf("unordered active cutoff bytes = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestUnorderedTailCheckpointsDuringIngest(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	line := strings.Repeat("x", 1<<20)
	for i := range 5 {
		rows := []store.Row{{TS: eventEpoch.Add(-time.Duration(i) * time.Second), Line: line}}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}
	preparing := s.wal.TrackIngestPreparation()
	defer preparing.Close()
	var idle idleObservation
	job := s.nextCompaction(ctx, false, &idle)
	if job.cutoff != 3 {
		t.Fatalf("checkpoint cutoff = %d, want the first three committed frames", job.cutoff)
	}
	rows := []store.Row{{TS: eventEpoch, Line: "newly committed"}}
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	requireCheckpointOK(t, s.compact(ctx, job))
	authority, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if authority.NextOrdinal != job.cutoff || authority.CommittedOrdinal != 6 {
		t.Fatalf("authority = %+v, want three checkpointed rows and all six committed rows", authority)
	}
}

func TestBulkCheckpointSealsWholeHeadAfterRefill(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	line := strings.Repeat("x", 1<<20)
	const batches = 5
	for i := range batches {
		rows := []store.Row{{TS: eventEpoch.Add(-time.Duration(i) * time.Second), Line: line}}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}

	// Automatic maintenance already saw a bulk group. The pending refill
	// is now between groups, so this WAL observation alone reports no bulk.
	_, release := s.PrepareIngest()
	defer release()
	idle := idleObservation{bulkSince: time.Now()}
	if job := s.nextCompaction(ctx, false, &idle); job.cutoff != 0 {
		t.Fatalf("started a partial checkpoint during refill: %+v", job)
	}

	// The wide refill has outlasted the bulk grace. A newly observed
	// durable frame must renew the quiet window even though the current
	// cohort no longer qualifies as bulk.
	wide := idleObservation{
		bulkSince: time.Now().Add(-2 * maintenanceBulkGrace),
		wideBulk:  true,
		ordinal:   batches - 1,
		headSince: time.Now().Add(-2 * maintenanceIdleInterval),
	}
	if job := s.nextCompaction(ctx, false, &wide); job.cutoff != 0 {
		t.Fatalf("checkpoint split an advancing wide refill after the bulk grace: %+v", job)
	}
	if wide.ordinal != batches || !wide.wideBulk {
		t.Fatalf("lost the observed wide refill at durable ordinal %d: %+v", batches, wide)
	}

	release()
	last := s.LastCommitOutcome()
	time.Sleep(time.Until(last.At.Add(maintenanceBulkQuiet)))
	job := s.nextCompaction(ctx, false, &idle)
	if job.active || job.cutoff != batches || job.suffixRead != 0 {
		t.Fatalf("quiet refill checkpoint = %+v, want whole durable head of %d rows", job, batches)
	}
	requireCheckpointOK(t, s.compact(ctx, job))
	authority, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if authority.NextOrdinal != batches || authority.CommittedOrdinal != batches || authority.CommittedEnd != authority.TailBase {
		t.Fatalf("selected authority = %+v, want %d rows and an empty tail", authority, batches)
	}
}

func TestWideRefillSealsWholeHeadWithPendingBody(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	rows := []store.Row{{TS: eventEpoch, Line: "committed before the stalled upload"}}
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	_, release := s.PrepareIngest()
	defer release()
	wide := idleObservation{
		bulkSince: time.Now().Add(-2 * maintenanceBulkGrace),
		wideBulk:  true,
		ordinal:   1,
		headSince: time.Now().Add(-maintenanceWideRefillQuiet),
	}
	job := s.nextCompaction(ctx, false, &wide)
	if job.cutoff != 1 || job.active || job.suffixRead != 0 {
		t.Fatalf("settled wide refill checkpoint = %+v, want the whole durable head", job)
	}
	requireCheckpointOK(t, s.compact(ctx, job))
	authority, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if authority.NextOrdinal != 1 || authority.CommittedOrdinal != 1 || authority.CommittedEnd != authority.TailBase {
		t.Fatalf("selected authority = %+v, want one checkpointed row and an empty tail", authority)
	}
}

func TestAutomaticCheckpointReusesTailDuringRefill(t *testing.T) {
	ctx := t.Context()
	dir := privateDataDir(t)
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		if s != nil {
			requireCheckpointOK(t, s.close(context.Background()))
		}
	})
	appendRow := func(ts time.Time, line string) {
		t.Helper()
		rows := []store.Row{{TS: ts, Line: line}}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}
	appendRow(eventEpoch, "seed")
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
	requireCheckpointOK(t, s.reclaim(ctx))
	before, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	line := strings.Repeat("x", (1<<20)-128)
	for i := range 5 {
		appendRow(eventEpoch.Add(-time.Duration(i+1)*time.Second), line)
	}
	preparing := s.wal.TrackIngestPreparation()
	defer preparing.Close()
	var idle idleObservation
	job := s.nextCompaction(ctx, false, &idle)
	if !job.active || job.cutoff != 5 {
		t.Fatalf("automatic cutoff = %+v, want four batches packed and one frame left for reuse", job)
	}
	appendRow(eventEpoch, "committed during refill")
	requireCheckpointOK(t, s.compact(ctx, job))
	after, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if after.Tail != before.Tail || after.TailBase != before.TailBase || after.NextOrdinal != job.cutoff || after.CommittedOrdinal != 7 {
		t.Fatalf("active authority: %+v", after)
	}
	requireCheckpointOK(t, s.reclaim(ctx))
	requireCheckpointOK(t, s.close(ctx))
	s = nil
	reopened, err := openRetained(dir)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, reopened.close(context.Background())) }()
	recovered, err := reopened.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if recovered != after {
		t.Fatalf("recovery changed committed authority: before=%+v after=%+v", after, recovered)
	}
	requireCheckpointOK(t, reopened.compact(ctx, compactionJob{cutoff: 7}))
	final, err := reopened.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if final.Tail == after.Tail || final.NextOrdinal != 7 || final.TailBase != final.CommittedEnd {
		t.Fatalf("final checkpoint did not retire the tail: %+v", final)
	}
}

func TestActiveCheckpointPacesRepeatedSuffixReads(t *testing.T) {
	started := time.Unix(1, 0)
	idle := idleObservation{
		lastActive:     started,
		activeCooldown: 100 * time.Millisecond,
		activeReadEnd:  32 << 20,
		activeReadSize: 24 << 20,
	}
	const covered = 8 << 20
	for _, tc := range []struct {
		name     string
		end      int64
		physical int64
		frames   int
		want     int64
	}{
		{"reread would dominate", 55 << 20, 55 << 20, 100, 0},
		{"enough new bytes", 56 << 20, 56 << 20, 100, 1 << 20},
		{"physical pressure", 55 << 20, wal.TailRebaseBytes, 100, 2 << 20},
		{"frame pressure", 55 << 20, 55 << 20, wal.MaxLiveFrames * 3 / 4, 47 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := idle.activeBytes(started.Add(time.Second), covered, tc.end, tc.physical, tc.frames, false); got != tc.want {
				t.Fatalf("active cutoff bytes = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestActiveCheckpointRetainsTailAcrossRestart(t *testing.T) {
	ctx := t.Context()
	dir := privateDataDir(t)
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		if s != nil {
			requireCheckpointOK(t, s.close(context.Background()))
		}
	})
	appendRow := func(line string) {
		t.Helper()
		payload := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"` + line + `"}`)
		rows, err := store.DecodeIngest(payload)
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.Append(payload, rows))
	}
	tailLines := func(c *wal.Capture) []string {
		t.Helper()
		var lines []string
		requireCheckpointOK(t, c.Scan(time.Time{}, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
			func(wal.Frame) (bool, error) { return true, nil },
			func(_ uint64, row store.Row) error {
				lines = append(lines, row.Line)
				return nil
			}))
		return lines
	}
	appendRow("seed")
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
	requireCheckpointOK(t, s.reclaim(ctx))
	appendRow("covered by active checkpoint")
	appendRow("first suffix row")
	old, err := s.wal.Capture(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, old.Release()) }()
	predecessor, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 2, active: true}))
	requireCheckpointOK(t, s.reclaim(ctx))
	active, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if active.Tail != predecessor.Tail || active.TailBase != predecessor.TailBase || active.NextOrdinal != 2 {
		t.Fatalf("active checkpoint did not select new coverage on the same tail: %+v", active)
	}
	current, err := s.wal.Capture(ctx)
	requireCheckpointOK(t, err)
	physical := current.TailBytes()
	requireCheckpointOK(t, current.Release())
	if physical != old.TailBytes() || physical <= active.CommittedEnd-active.CoveredOffset {
		t.Fatalf("physical tail bytes = %d, before = %d, uncovered = %d", physical, old.TailBytes(), active.CommittedEnd-active.CoveredOffset)
	}
	if got := tailLines(old); !slices.Equal(got, []string{"covered by active checkpoint", "first suffix row"}) {
		t.Fatalf("old capture rows: %v", got)
	}
	requireCheckpointOK(t, old.Release())
	appendRow("second suffix row")
	checkPage := func() {
		t.Helper()
		view, err := s.pin(ctx)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, view.close()) }()
		stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		req := httpapi.PageRequest{Filter: httpapi.PageFilter{Start: stamp, End: stamp.Add(time.Second)}, Limit: 10}
		page, err := view.page(ctx, req, nil, store.NewQueryWork(ctx, 4<<20))
		requireCheckpointOK(t, err)
		var got []store.Row
		for _, row := range page.Rows {
			got = append(got, row.Row)
		}
		want := []store.Row{
			{TS: stamp, Line: "seed"},
			{TS: stamp, Line: "covered by active checkpoint"},
			{TS: stamp, Line: "first suffix row"},
			{TS: stamp, Line: "second suffix row"},
		}
		if page.More || !slices.Equal(got, want) {
			t.Fatalf("page across cutover = %+v, want %+v", got, want)
		}
	}
	checkPage()
	last, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, s.close(ctx))
	s = nil

	// Simulate process death after bytes reach the selected inode but
	// before that batch can install its committed boundary.
	tail, err := os.OpenFile(filepath.Join(dir, last.Tail), os.O_WRONLY, 0)
	requireCheckpointOK(t, err)
	interrupted := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"interrupted`)
	n, writeErr := tail.WriteAt(interrupted, last.CommittedEnd-last.TailBase)
	requireCheckpointOK(t, errors.Join(writeErr, tail.Sync(), tail.Close()))
	if n != len(interrupted) {
		t.Fatal(io.ErrShortWrite)
	}

	s, err = openRetained(dir)
	requireCheckpointOK(t, err)
	info, err := s.root.Stat(last.Tail)
	requireCheckpointOK(t, err)
	if info.Size() != last.CommittedEnd-last.TailBase {
		t.Fatalf("recovery left interrupted bytes in the selected tail, size=%d", info.Size())
	}
	checkPage()
	recovered, err := s.wal.Capture(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, recovered.Release()) }()
	if got := tailLines(recovered); !slices.Equal(got, []string{"first suffix row", "second suffix row"}) {
		t.Fatalf("recovered suffix rows: %v", got)
	}
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 4}))
	final, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	if final.Tail == active.Tail || final.TailBase != final.CommittedEnd || final.NextOrdinal != 4 {
		t.Fatalf("full checkpoint did not rebase the tail: %+v", final)
	}
	requireCheckpointOK(t, s.reclaim(ctx))
	if _, err := s.root.Stat(active.Tail); err != nil {
		t.Fatalf("rebased tail unlinked while pinned: %v", err)
	}
	requireCheckpointOK(t, recovered.Release())
	requireCheckpointOK(t, s.reclaim(ctx))
	if _, err := s.root.Stat(active.Tail); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rebased tail survived pin drain: %v", err)
	}
}

func TestCheckpointRejectsChangedPinnedPredecessor(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, string)
	}{
		{"missing segment", func(t *testing.T, name string) {
			requireCheckpointOK(t, os.Remove(name))
		}},
		{"different inode with identical bytes", func(t *testing.T, name string) {
			b, err := os.ReadFile(name)
			requireCheckpointOK(t, err)
			requireCheckpointOK(t, os.WriteFile(name+".replacement", b, 0600))
			requireCheckpointOK(t, os.Rename(name+".replacement", name))
		}},
		{"symlink to original inode", func(t *testing.T, name string) {
			saved := name + ".saved"
			requireCheckpointOK(t, os.Rename(name, saved))
			requireCheckpointOK(t, os.Symlink(filepath.Base(saved), name))
		}},
		{"additional hard link", func(t *testing.T, name string) {
			requireCheckpointOK(t, os.Link(name, name+".alias"))
		}},
		{"same inode and mtime with changed bytes", func(t *testing.T, name string) {
			info, err := os.Stat(name)
			requireCheckpointOK(t, err)
			b, err := os.ReadFile(name)
			requireCheckpointOK(t, err)
			b[len(b)-1] ^= 1
			requireCheckpointOK(t, os.WriteFile(name, b, 0600))
			requireCheckpointOK(t, os.Chtimes(name, info.ModTime(), info.ModTime()))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := privateDataDir(t)
			s, err := openRetained(dir)
			requireCheckpointOK(t, err)
			defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
			payload := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"checkpoint identity"}`)
			batch, err := store.DecodeValidatedBatch(payload)
			requireCheckpointOK(t, err)
			requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
			requireCheckpointOK(t, s.reclaim(ctx))
			requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))
			before, err := s.wal.ReadAuthority()
			requireCheckpointOK(t, err)
			manifestBytes, err := os.ReadFile(filepath.Join(dir, s.manifest))
			requireCheckpointOK(t, err)
			m, _, err := checkpoint.DecodeManifest(manifestBytes)
			requireCheckpointOK(t, err)
			tc.change(t, filepath.Join(dir, m.Segments[0].Name))

			err = s.compact(ctx, compactionJob{cutoff: 2})
			if !errors.Is(err, history.ErrIntegrity) {
				t.Fatalf("compact = %v, want integrity failure", err)
			}
			after, err := s.wal.ReadAuthority()
			requireCheckpointOK(t, err)
			if after != before || s.checkpointStatus().Rows != 1 {
				t.Fatalf("checkpoint changed: authority=%+v status=%+v", after, s.checkpointStatus())
			}
			got, err := os.ReadFile(filepath.Join(dir, s.manifest))
			requireCheckpointOK(t, err)
			if !bytes.Equal(got, manifestBytes) {
				t.Fatal("failed publication changed the selected manifest")
			}
		})
	}
}

func TestCheckpointPreparationRefusalLeavesPredecessor(t *testing.T) {
	previousProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(previousProcs)
	dir := privateDataDir(t)
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	appendRows := func(line string, count int) {
		t.Helper()
		payload := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"` + line + `"}`)
		rows, err := store.DecodeIngest(payload)
		requireCheckpointOK(t, err)
		for range count {
			requireCheckpointOK(t, s.Append(payload, rows))
		}
	}
	ctx := t.Context()
	appendRows("seed", 1)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
	requireCheckpointOK(t, s.reclaim(ctx))
	appendRows(strings.Repeat("x", 1<<20), 9)
	old, err := s.wal.ReadAuthority()
	requireCheckpointOK(t, err)
	tails := func() []string {
		t.Helper()
		entries, err := os.ReadDir(dir)
		requireCheckpointOK(t, err)
		var names []string
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "bog.wal.tail-") {
				names = append(names, entry.Name())
			}
		}
		return names
	}
	before := tails()
	view, err := s.pin(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, view.close()) }()
	cutoff, ok := view.tail.Cutoff(2)
	if !ok {
		t.Fatal("missing first committed frame boundary")
	}
	ticket, err := s.catalog.ReserveReplacement(ctx)
	requireCheckpointOK(t, err)
	defer ticket.Close()
	if old.CommittedEnd-cutoff < 8<<20 {
		t.Fatal("fixture does not exercise concurrent suffix preparation")
	}
	boundary := wal.Authority{
		Sequence: old.Sequence + 1, CoveredOffset: cutoff, NextOrdinal: 2,
		CommittedEnd: old.CommittedEnd, CommittedOrdinal: old.CommittedOrdinal,
	}
	staged, err := s.wal.PrepareCapturedReplacement(ctx, boundary, old.Generation, view.tail, false)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, staged.Close()) }()
	published, err := s.publisher.PublishPreparedRecoveryView(ctx, view, cutoff, 2,
		func(ctx context.Context, g checkpoint.PreparedGeneration) error {
			name := checkpoint.GenerationManifestName(g.ID())
			saved := name + ".saved"
			requireCheckpointOK(t, s.root.Rename(name, saved))
			point := checkpoint.RecoveryPoint{
				Generation: g.ID(), CoveredOffset: cutoff, NextOrdinal: 2,
				CommittedEnd: old.CommittedEnd, CommittedOrdinal: old.CommittedOrdinal,
			}
			selected, err := s.prepareCheckpoint(ctx, ticket, g, point, old.Sequence+1,
				false, time.Now(), func(context.Context) (*wal.PreparedReplacement, error) { return staged, nil })
			requireCheckpointOK(t, s.root.Rename(saved, name))
			if selected || !errors.Is(err, os.ErrNotExist) || errors.Is(err, wal.ErrUncertain) {
				t.Errorf("missing successor selected=%t, err=%v", selected, err)
			}
			return errors.Join(checkpoint.ErrSelectionUnchanged, err)
		})
	if published != nil || !errors.Is(err, checkpoint.ErrSelectionUnchanged) || errors.Is(err, checkpoint.ErrPublicationUncertain) {
		t.Fatalf("missing successor published=%v, err=%v", published, err)
	}
	ticket.Close()
	requireCheckpointOK(t, staged.Close())
	if got := tails(); !slices.Equal(got, before) {
		t.Fatalf("refusal left staged tail: %v, before %v", got, before)
	}
	if got, err := s.wal.ReadAuthority(); err != nil || got != old {
		t.Fatalf("refusal changed authority: %+v, %v", got, err)
	}

	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 2}))
	requireCheckpointOK(t, s.reclaim(ctx))
	if got := tails(); len(got) != 2 || !slices.Contains(got, old.Tail) {
		t.Fatalf("replacement discarded predecessor while captured: %v", got)
	}
	requireCheckpointOK(t, view.close())
	requireCheckpointOK(t, s.reclaim(ctx))
	if got := tails(); len(got) != 1 || slices.Contains(got, old.Tail) {
		t.Fatalf("replacement did not reclaim drained predecessor: %v", got)
	}
	if got, err := s.wal.ReadAuthority(); err != nil || got.NextOrdinal != 2 || got.CommittedOrdinal != 10 {
		t.Fatalf("retry selected %+v, %v", got, err)
	}
}
