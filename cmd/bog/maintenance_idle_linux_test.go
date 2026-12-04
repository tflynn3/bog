package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
	"bog/internal/wal"
)

func TestIdleObservation(t *testing.T) {
	var o idleObservation
	now := time.Now()
	if o.due(now, 0, 0, true, false) {
		t.Fatal("empty suffix due")
	}
	if o.due(now, 1, 0, false, false) {
		t.Fatal("new suffix due")
	}
	if o.due(now.Add(maintenanceIdleInterval-time.Millisecond), 1, 0, false, false) {
		t.Fatal("early suffix due")
	}
	if o.due(now.Add(maintenanceIdleInterval), 2, 0, false, false) {
		t.Fatal("append did not reset idle")
	}
	if !o.due(now.Add(2*maintenanceIdleInterval), 2, 0, false, false) {
		t.Fatal("quiet suffix not due")
	}
	if !o.due(now, 3, 2, true, false) {
		t.Fatal("threshold not immediate")
	}
	if o.due(now, 3, 3, true, false) {
		t.Fatal("covered suffix due")
	}
	var stalled idleObservation
	if stalled.due(now, 1, 0, false, false) ||
		stalled.due(now.Add(3*maintenanceIdleInterval), 1, 0, false, true) {
		t.Fatal("slow append was classified as idle")
	}
	if !stalled.due(now.Add(4*maintenanceIdleInterval), 1, 0, false, false) {
		t.Fatal("quiet period after append was not observed")
	}
	if !stalled.due(now, 1, 0, true, true) {
		t.Fatal("pending append held back a threshold checkpoint")
	}

}

func TestBulkCheckpointDeferral(t *testing.T) {
	now := time.Unix(60, 0)
	for _, tc := range []struct {
		name                   string
		elapsed                time.Duration
		active, bulk, pressure bool
		want                   bool
	}{
		{name: "short group within refill", active: true, elapsed: maintenanceBulkQuiet, want: true},
		{name: "quiet head"},
		{name: "maximum grace elapsed", elapsed: maintenanceBulkGrace, active: true, bulk: true},
		{name: "capacity pressure", active: true, bulk: true, pressure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var idle idleObservation
			if !idle.deferBulk(now, true, true, false) {
				t.Fatal("bulk burst did not defer the first checkpoint")
			}
			if got := idle.deferBulk(now.Add(tc.elapsed), tc.active, tc.bulk, tc.pressure); got != tc.want {
				t.Fatalf("defer checkpoint = %t, want %t", got, tc.want)
			}
		})
	}
	var idle idleObservation
	if idle.deferBulk(now, true, false, false) {
		t.Fatal("deferred a paced checkpoint before observing a bulk refill")
	}
}

func TestLiveReplayCheckpointDeferral(t *testing.T) {
	now := time.Unix(60, 0)
	var idle idleObservation
	idle.due(now, 1, 0, true, false)
	if !idle.deferLiveReplay(now, true) {
		t.Fatal("checkpoint did not give an overflowing reader time to catch up")
	}
	deadline := now.Add(maintenanceLiveReplayGrace)
	idle.due(deadline.Add(-time.Millisecond), 2, 0, true, false)
	if idle.deferLiveReplay(deadline, true) {
		t.Fatal("a new commit extended the grace for a stalled reader")
	}
	if idle.deferLiveReplay(deadline, false) || !idle.liveReplayUntil.IsZero() {
		t.Fatal("a caught-up reader did not end the grace")
	}
	if !idle.deferLiveReplay(deadline, true) {
		t.Fatal("a later overflow at a fresh head did not receive grace")
	}

	idle = idleObservation{}
	idle.due(now, 1, 0, true, true)
	settled := now.Add(maintenanceIdleInterval)
	idle.due(settled, 1, 0, true, true)
	if idle.deferLiveReplay(settled, true) {
		t.Fatal("replay delayed a checkpoint at an already settled head")
	}
}

func TestLiveReplayGraceAllowsQuietCheckpointAfterDisconnect(t *testing.T) {
	s, err := openRetained(t.TempDir())
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	sub, err := s.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	defer sub.Close()

	payload := []byte(`{"ts":"2026-01-01T00:00:00Z","line":"` + strings.Repeat("x", 3<<20) + `"}`)
	batch, err := store.DecodeBorrowedValidatedBatch(payload)
	requireCheckpointOK(t, err)
	const rows = 6 // Cover the byte trigger and overflow the idle subscriber's queue.
	for range rows {
		requireCheckpointOK(t, s.AppendValidatedContext(t.Context(), batch))
	}
	last := s.wal.LastCommitOutcome()
	time.Sleep(time.Until(last.At.Add(maintenanceBulkQuiet)))

	var idle idleObservation
	if job := s.nextCompaction(t.Context(), false, &idle); job.cutoff != 0 || idle.liveReplayUntil.IsZero() {
		t.Fatalf("quiet suffix should wait for live replay, got job %+v", job)
	}
	sub.Close()
	if job := s.nextCompaction(t.Context(), false, &idle); job.cutoff != rows || job.active {
		t.Fatalf("quiet suffix should pack through row %d after disconnect, got job %+v", rows, job)
	}
}

func TestIntakeHeapLimitFollowsWideBulkRefill(t *testing.T) {
	const operatorLimit = 56 << 20
	previous := debug.SetMemoryLimit(defaultHeapLimit)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })
	s := &retained{bulkHeapLimit: operatorLimit}
	wide := wal.CheckpointIntake{Bulk: true, WriterPeak: standaloneIngestRequests}
	check := func(intake wal.CheckpointIntake, packing bool, want int64) {
		t.Helper()
		s.updateIntakeHeapLimit(intake, packing)
		if got := debug.SetMemoryLimit(-1); got != want {
			t.Fatalf("heap limit = %d, want %d", got, want)
		}
	}
	check(wal.CheckpointIntake{Bulk: true, WriterPeak: 4}, false, defaultHeapLimit)
	check(wide, false, operatorLimit)
	check(wide, true, defaultHeapLimit)
	check(wide, false, operatorLimit)
	check(wal.CheckpointIntake{WriterPeak: standaloneIngestRequests}, false, defaultHeapLimit)

	const lowerLimit = 32 << 20
	debug.SetMemoryLimit(lowerLimit)
	s.bulkHeapLimit = 0
	check(wide, false, lowerLimit)
}

func TestInteractiveCheckpointWaitsForLargerTail(t *testing.T) {
	s, err := openRetained(t.TempDir())
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	data := make([]byte, 3<<20)
	line := copy(data, `{"ts":"2025-01-01T00:00:00Z","line":"backfill"}`)
	for i := line; i < len(data); i++ {
		data[i] = '\n'
	}
	batch, err := store.DecodeBorrowedValidatedBatch(data)
	requireCheckpointOK(t, err)
	check := func(appends int, interactiveDue bool) {
		t.Helper()
		for range appends {
			requireCheckpointOK(t, s.AppendValidatedContext(t.Context(), batch))
		}
		capture, err := s.wal.Capture(t.Context())
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, capture.Release()) }()
		covered := s.current.Boundary.CoveredOffset
		if !checkpointDue(capture, covered, false) || checkpointDue(capture, covered, true) != interactiveDue {
			t.Fatalf("checkpoint due at %d bytes, interactive should be %t", capture.CommittedEnd()-covered, interactiveDue)
		}
	}
	check(6, false)
	check(5, true)
}

func TestIdleCheckpointPinAndRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := openRetained(dir)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"ts":"2025-01-01T00:00:00Z","line":"quiet"}`)
	rows, err := store.DecodeIngest(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	view, err := s.pinLocked(t.Context())
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	s.startMaintenance(false)
	wait := func(f func() bool) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for !f() {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for maintenance")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	wait(func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.current.Boundary.NextOrdinal == 1 && len(s.retired) > 0
	})
	s.mu.Lock()
	old := s.retired[0].tail.Name
	s.mu.Unlock()
	if _, err := os.Stat(filepath.Join(dir, old)); err != nil {
		t.Fatalf("pinned WAL missing: %v", err)
	}
	if err := view.close(); err != nil {
		t.Fatal(err)
	}
	wait(func() bool { _, err := os.Stat(filepath.Join(dir, old)); return errors.Is(err, os.ErrNotExist) })
	s.stopMaintenance()
	if err := s.close(context.Background()); err != nil {
		t.Fatal(err)
	}
	s, err = openRetained(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if s.current.Boundary.NextOrdinal != 1 {
		t.Fatalf("restart boundary: %d", s.current.Boundary.NextOrdinal)
	}
}
