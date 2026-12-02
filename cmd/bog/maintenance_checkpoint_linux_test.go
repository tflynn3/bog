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
		{"small tail", 2 << 20, 2 << 20},
		{"active burst", 16 << 20, 4 << 20},
		{"growing backlog", 64 << 20, 12 << 20},
		{"sustained pressure", wal.MaxTailBytes / 4, wal.MaxTailBytes / 6},
		{"one-third capacity", wal.MaxTailBytes / 3, wal.MaxTailBytes / 3},
		{"high water", wal.MaxTailBytes, wal.MaxTailBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := activeCheckpointBytes(tc.tail); got != tc.want {
				t.Fatalf("active cutoff bytes = %d, want %d", got, tc.want)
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
	selected, err := s.prepareCheckpoint(ctx, ticket, point, old.Sequence+1, hex.EncodeToString(s.current.ID[:]), time.Now())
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
