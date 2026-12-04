package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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
		name            string
		elapsed         time.Duration
		threshold, bulk bool
		physical        int64
		frames          int
	}{
		{name: "gap between waves", threshold: true},
		{name: "no eligible work", bulk: true},
		{name: "maximum grace elapsed", elapsed: maintenanceBulkGrace, threshold: true, bulk: true},
		{name: "physical pressure", threshold: true, bulk: true, physical: wal.TailRebaseBytes},
		{name: "frame pressure", threshold: true, bulk: true, frames: 3 * wal.MaxLiveFrames / 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var idle idleObservation
			if !idle.deferBulk(now, true, true, 20<<20, 100) {
				t.Fatal("bulk burst did not defer the first checkpoint")
			}
			if idle.deferBulk(now.Add(tc.elapsed), tc.threshold, tc.bulk, tc.physical, tc.frames) {
				t.Fatal("bulk burst deferred a due checkpoint past its budget")
			}
		})
	}
	var idle idleObservation
	if !idle.deferBulk(now, true, true, wal.TailRebaseBytes-1, 100) {
		t.Fatal("started packing during a bulk commit below the rebase watermark")
	}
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
