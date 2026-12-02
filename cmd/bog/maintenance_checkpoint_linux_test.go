package main

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestActiveCheckpointBytes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tail, want int64
	}{
		{"small tail", 512 << 10, 512 << 10},
		{"active burst", 16 << 20, 1 << 20},
		{"growing backlog", 64 << 20, 4 << 20},
		{"growing pressure", wal.MaxTailBytes / 4, 8 << 20},
		{"sustained pressure", wal.MaxTailBytes / 3, wal.MaxTailBytes / 4},
		{"full observed boundary", 3 * wal.MaxTailBytes / 8, 3 * wal.MaxTailBytes / 8},
		{"high water", wal.MaxTailBytes, wal.MaxTailBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := activeCheckpointBytes(tc.tail); got != tc.want {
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
	if got := tailLines(old); !slices.Equal(got, []string{"covered by active checkpoint", "first suffix row"}) {
		t.Fatalf("old capture rows: %v", got)
	}
	requireCheckpointOK(t, old.Release())
	appendRow("second suffix row")
	requireCheckpointOK(t, s.close(ctx))

	s, err = openRetained(dir)
	requireCheckpointOK(t, err)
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
	capture, err := s.wal.Capture(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, capture.Release()) }()
	cutoff, ok := capture.Cutoff(2)
	if !ok {
		t.Fatal("missing first committed frame boundary")
	}
	digest, err := rangeDigest(capture, cutoff, old.CommittedEnd)
	requireCheckpointOK(t, err)
	ticket, err := s.catalog.ReserveReplacement(ctx)
	requireCheckpointOK(t, err)
	defer ticket.Close()
	point := checkpoint.RecoveryPoint{
		Generation: [32]byte{1}, CoveredOffset: cutoff, NextOrdinal: 2,
		CommittedEnd: old.CommittedEnd, CommittedOrdinal: old.CommittedOrdinal, SuffixSHA256: digest,
	}
	if point.CommittedEnd-point.CoveredOffset < 8<<20 {
		t.Fatal("fixture does not exercise concurrent suffix preparation")
	}
	lock, err := checkpoint.LockPublication(s.dir, true)
	requireCheckpointOK(t, err)
	selected, err := s.prepareCheckpoint(ctx, ticket, point, old.Sequence+1, hex.EncodeToString(s.current.ID[:]), time.Now(), false)
	requireCheckpointOK(t, lock.Close())
	if selected || err == nil || errors.Is(err, wal.ErrUncertain) {
		t.Fatalf("missing successor selected=%t, err=%v", selected, err)
	}
	ticket.Close()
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
	requireCheckpointOK(t, capture.Release())
	requireCheckpointOK(t, s.reclaim(ctx))
	if got := tails(); len(got) != 1 || slices.Contains(got, old.Tail) {
		t.Fatalf("replacement did not reclaim drained predecessor: %v", got)
	}
	if got, err := s.wal.ReadAuthority(); err != nil || got.NextOrdinal != 2 || got.CommittedOrdinal != 10 {
		t.Fatalf("retry selected %+v, %v", got, err)
	}
}
