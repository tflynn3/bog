package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/store"
)

func TestBackupDuringIngestAndCompaction(t *testing.T) {
	for _, tc := range []struct {
		name    string
		covered uint64
	}{{"ordinary WAL", 0}, {"selected generation", 4}} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			s, _, handler := newBackupTestServer(t, "-backup-dir", parent)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			rows := checkpointTestRows(8)
			rows[4], rows[5] = rows[0], rows[2] // Preserve a duplicate and a tie across the boundary.
			ingest := func(batch []store.Row) {
				t.Helper()
				out := backupTestRequest(ctx, handler, "POST", "/ingest", string(encodeCheckpointBatch(t, batch)))
				if out.Code != http.StatusNoContent {
					t.Fatalf("ingest returned %d %q", out.Code, out.Body)
				}
			}
			ingest(rows[:4])
			if tc.covered != 0 {
				requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: tc.covered}))
				requireCheckpointOK(t, s.reclaim(ctx))
			}
			ingest(rows[4:6])
			oldManifest := s.manifest

			unlock := lockBackupTestPublisher(t, parent)
			done := startBackupTestRequest(t, ctx, handler, `{"name":"live"}`)
			waitForBackupCapture(t, ctx, s, done)
			ingest(rows[6:]) // This batch commits before the backup can publish.
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
			requireCheckpointOK(t, s.reclaim(ctx))
			assertBackupCaptures(t, s, 1)
			_, err := s.root.Stat(oldManifest)
			requireCheckpointOK(t, err)

			unlock()
			out := awaitBackupResponse(t, done)
			if out.Code != http.StatusCreated {
				t.Fatalf("backup returned %d %q", out.Code, out.Body)
			}
			bundle := filepath.Join(parent, "live")
			metadata, err := os.ReadFile(filepath.Join(bundle, "bog.backup"))
			requireCheckpointOK(t, err)
			receipt := readBackupReceipt(t, out)
			if want := (backup.Receipt{Rows: 6, RecoveryPoint: fmt.Sprintf("%x", sha256.Sum256(metadata))}); receipt != want {
				t.Fatalf("receipt = %+v, want %+v", receipt, want)
			}
			point, err := backup.Verify(ctx, bundle)
			requireCheckpointOK(t, err)
			if point.NextOrdinal != tc.covered || point.CommittedEnd <= point.CoveredOffset {
				t.Fatalf("unexpected checkpoint and suffix bounds: %+v", point)
			}
			assertBackupCaptures(t, s, 0)
			requireCheckpointOK(t, s.reclaim(ctx))
			if _, err := s.root.Stat(oldManifest); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("predecessor manifest after release: %v", err)
			}
			ingest(rows[6:])

			restored := filepath.Join(t.TempDir(), "restored")
			requireCheckpointOK(t, backup.Restore(ctx, bundle, restored))
			want := slices.Clone(rows[:6])
			slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
			verifyMixedBackup(t, restored, want)
			active, err := openRetained(restored)
			requireCheckpointOK(t, err)
			defer func() { requireCheckpointOK(t, active.close(context.Background())) }()
			authority, err := active.wal.ReadAuthority()
			requireCheckpointOK(t, err)
			if authority.CommittedOrdinal != receipt.Rows || authority.CommittedEnd != point.CommittedEnd {
				t.Fatalf("writable restore authority = %+v, want capture %+v", authority, point)
			}
		})
	}
}

type backupReaderAtFunc func([]byte, int64) (int, error)

func (f backupReaderAtFunc) ReadAt(b []byte, off int64) (int, error) { return f(b, off) }

func TestDigestBackupSuffix(t *testing.T) {
	const start = 8
	data := bytes.Repeat([]byte("suffix-"), 16<<10)
	input := bytes.NewReader(append(make([]byte, start), data...))
	for _, tc := range []struct {
		name      string
		extra     int64
		cancel    bool
		wantError error
	}{
		{"bounded suffix", 0, false, nil},
		{"truncated suffix", 1, false, io.ErrUnexpectedEOF},
		{"cancel between chunks", 0, true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reads := 0
			size := int64(len(data)) + tc.extra
			view := &recoveryView{
				input: backupReaderAtFunc(func(b []byte, off int64) (int, error) {
					reads++
					if tc.cancel {
						cancel()
					}
					return input.ReadAt(b, off)
				}),
				point: checkpoint.RecoveryPoint{CoveredOffset: start, CommittedEnd: start + size},
			}
			got, err := digestBackupSuffix(ctx, view, size)
			if !errors.Is(err, tc.wantError) {
				t.Fatalf("digest error = %v, want %v", err, tc.wantError)
			}
			if tc.wantError == nil && got != sha256.Sum256(data) {
				t.Fatalf("digest = %x, want %x", got, sha256.Sum256(data))
			}
			if tc.cancel && reads != 1 {
				t.Fatalf("reads before cancellation = %d, want 1", reads)
			}
		})
	}
}
