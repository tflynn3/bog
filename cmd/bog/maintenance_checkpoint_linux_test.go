package main

import (
	"testing"

	"bog/internal/wal"
)

func TestActiveCheckpointBytes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tail, want int64
	}{
		{"small tail", 2 << 20, 2 << 20},
		{"active burst", 16 << 20, 4 << 20},
		{"growing backlog", 64 << 20, 8 << 20},
		{"sustained pressure", wal.MaxTailBytes * 3 / 8, wal.MaxTailBytes / 4},
		{"half capacity", wal.MaxTailBytes / 2, wal.MaxTailBytes / 2},
		{"high water", wal.MaxTailBytes, wal.MaxTailBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := activeCheckpointBytes(tc.tail); got != tc.want {
				t.Fatalf("active cutoff bytes = %d, want %d", got, tc.want)
			}
		})
	}
}
