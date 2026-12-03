package wal

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestSerialCommitFailureAndRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, operation string
		fail            func(*testing.T, *Log) func()
		wantErr         error
		uncertain       bool
	}{
		{
			name: "stage selector", operation: "marker_preparation", wantErr: syscall.ENOTDIR,
			fail: func(t *testing.T, l *Log) func() {
				dir, wal := l.dir, l.f
				l.dir = wal.(*os.File)
				syncs := 0
				l.f = beforeSyncFile{wal, func() error {
					syncs++
					return nil
				}}
				return func() {
					l.dir, l.f = dir, wal
					if syncs != 1 {
						t.Errorf("WAL syncs after selector staging failed = %d, want one rollback sync", syncs)
					}
				}
			},
		},
		{
			name: "sync WAL", operation: "wal_sync", wantErr: syscall.ENOSPC,
			fail: func(_ *testing.T, l *Log) func() {
				f := l.f
				l.f = &eventSyncFailure{file: f}
				return func() { l.f = f }
			},
		},
		{
			name: "rename selector", operation: "marker_rename", wantErr: ErrUncertain, uncertain: true,
			fail: func(t *testing.T, l *Log) func() {
				if err := l.root.Rename(markerName, "old-marker"); err != nil {
					t.Fatal(err)
				}
				if err := l.root.Mkdir(markerName, 0700); err != nil {
					t.Fatal(err)
				}
				return func() {
					if err := errors.Join(l.root.Remove(markerName), l.root.Rename("old-marker", markerName)); err != nil {
						t.Fatal(err)
					}
				}
			},
		},
		{
			name: "sync selected directory", operation: "marker_sync", wantErr: syscall.EIO, uncertain: true,
			fail: func(_ *testing.T, l *Log) func() {
				syncDir := l.syncDir
				l.syncDir = func() error { return syscall.EIO }
				return func() { l.syncDir = syncDir }
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			if err := l.EnableEventSearch(t.Context()); err != nil {
				t.Fatal(err)
			}
			seed, err := store.DecodeValidatedBatch([]byte(`{"ts":"2026-01-02T00:00:00Z","line":"seed"}`))
			if err != nil {
				t.Fatal(err)
			}
			if err := l.AppendValidated(seed); err != nil {
				t.Fatal(err)
			}
			before := mustCapture(t, l)
			event := `{"ts":"2026-01-02T00:00:00Z","line":"Jan  2 00:00:00 edge sshd[42]: Accepted password for ana from 192.0.2.10 port 4242 ssh2"}` + "\n"
			batch, err := store.DecodeValidatedBatch([]byte(event + event +
				`{"ts":"2026-01-02T00:00:00Z","line":" 雪\t0007 "}`))
			if err != nil {
				t.Fatal(err)
			}
			l.PreferSerialCommitsDuringRawReads()
			restore := tc.fail(t, l)
			l.ObserveRawQuery()
			err = l.AppendValidated(batch)
			restore()
			if !errors.Is(err, tc.wantErr) || errors.Is(err, ErrUncertain) != tc.uncertain {
				t.Fatalf("append error = %v, want %v (uncertain=%t)", err, tc.wantErr, tc.uncertain)
			}
			state := CommitRolledBack
			if tc.uncertain {
				state = CommitUncertain
			}
			if outcome := l.LastCommitOutcome(); outcome.State != state || outcome.Operation != tc.operation {
				t.Fatalf("outcome = %+v, want %s %s", outcome, state, tc.operation)
			}
			if tc.uncertain {
				view, err := l.Capture(t.Context())
				if view != nil {
					t.Fatalf("capture after uncertain append returned a view: %v", errors.Join(err, view.Release()))
				}
				if !errors.Is(err, ErrUncertain) {
					t.Fatalf("capture after uncertain append = %v", err)
				}
			} else {
				after := mustCapture(t, l)
				if after.CommittedEnd() != before.CommittedEnd() || after.NextOrdinal() != before.NextOrdinal() ||
					after.lease.eventEnd != before.lease.eventEnd {
					t.Fatal("rolled-back append advanced its raw or event boundary")
				}
				info, err := os.Stat(filepath.Join(dir, "bog.wal"))
				if err != nil || info.Size() != before.CommittedEnd() {
					t.Fatalf("WAL after rollback = %v, %v", info, err)
				}
				entries, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				for _, entry := range entries {
					if strings.HasPrefix(entry.Name(), markerStagePrefix) {
						t.Fatalf("rollback leaked stage %q", entry.Name())
					}
				}
				l.ObserveRawQuery()
				if err := l.AppendValidated(batch); err != nil {
					t.Fatal(err)
				}
				if now := mustCapture(t, l); now.lease.eventEnd <= before.lease.eventEnd {
					t.Fatal("retry did not publish event postings")
				}
			}
			check := func(c *Capture, want []store.Row) {
				t.Helper()
				first := want[0].TS
				var got []store.Row
				err := c.ScanLiteral(t.Context(), first, first.Add(time.Millisecond), "", nil, nil, func(ordinal uint64, row store.Row) error {
					if ordinal != uint64(len(got)) {
						t.Errorf("ordinal = %d, want %d", ordinal, len(got))
					}
					got = append(got, row)
					return nil
				})
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("scan = %+v, %v, want %+v", got, err, want)
				}
			}
			check(before, seed.Rows())
			closeLog(t, l)
			reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			want := seed.Rows()
			if tc.operation != "marker_rename" {
				want = append(want, batch.Rows()...)
			}
			check(mustCapture(t, reopened), want)
		})
	}
}
