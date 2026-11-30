package readiness

import (
	"errors"
	"os"
	"syscall"
	"testing"

	"bog/internal/wal"
)

func TestProjectSnapshotsUseOneFilesystemObservation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		disk          syscall.Statfs_t
		probeErr      error
		latest        wal.CommitOutcome
		recovering    bool
		ready         bool
		full          bool
		wantAvailable *uint64
	}{
		{
			name: "headroom before first write", disk: syscall.Statfs_t{Bavail: 2, Frsize: 4096},
			ready: true, wantAvailable: new(uint64(8192)),
		},
		{
			name: "full despite durable commit", disk: syscall.Statfs_t{Frsize: 4096},
			latest: wal.CommitOutcome{State: wal.CommitDurable}, full: true, wantAvailable: new(uint64(0)),
		},
		{
			name: "low headroom", disk: syscall.Statfs_t{Bavail: 1, Frsize: 4096},
			wantAvailable: new(uint64(4096)),
		},
		{
			name: "index still recovering", disk: syscall.Statfs_t{Bavail: 2, Frsize: 4096},
			recovering: true, wantAvailable: new(uint64(8192)),
		},
		{
			name: "confirmed ENOSPC", disk: syscall.Statfs_t{Bavail: 2, Frsize: 4096},
			latest: wal.CommitOutcome{State: wal.CommitRolledBack, Category: "enospc"}, full: true, wantAvailable: new(uint64(8192)),
		},
		{
			name: "non-space rollback", disk: syscall.Statfs_t{Bavail: 2, Frsize: 4096},
			latest: wal.CommitOutcome{State: wal.CommitRolledBack, Category: "eio"}, wantAvailable: new(uint64(8192)),
		},
		{
			name: "uncertain commit", disk: syscall.Statfs_t{Bavail: 2, Frsize: 4096},
			latest: wal.CommitOutcome{State: wal.CommitUncertain, Category: "enospc"}, wantAvailable: new(uint64(8192)),
		},
		{name: "unavailable sampling", probeErr: syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			fs, err := observeFilesystem(func(result *syscall.Statfs_t) error {
				calls++
				*result = tc.disk
				return tc.probeErr
			})
			if !errors.Is(err, tc.probeErr) {
				t.Fatalf("filesystem error = %v, want %v", err, tc.probeErr)
			}
			snap := fs.ProjectSnapshot(tc.latest, !tc.recovering)
			if snap.Ready != tc.ready || snap.DiskFull != tc.full || snap.EventIndexRecovering != tc.recovering {
				t.Fatalf("project snapshot = %+v, want ready=%t full=%t recovering=%t", snap, tc.ready, tc.full, tc.recovering)
			}
			retry := fs.ProjectSnapshot(wal.CommitOutcome{State: wal.CommitDurable}, true)
			if retry.Ready != (tc.probeErr == nil && tc.disk.Bavail >= 2) || calls != 1 {
				t.Fatalf("durable project snapshot = %+v after %d probes", retry, calls)
			}
			for _, bytes := range []*uint64{fs.AvailableBytes(), snap.AvailableBytes, retry.AvailableBytes} {
				if (bytes == nil) != (tc.wantAvailable == nil) || bytes != nil && *bytes != *tc.wantAvailable {
					t.Errorf("available bytes = %v, want %v", bytes, tc.wantAvailable)
				}
			}
		})
	}
}

func TestObserveFilesystemClosedDirectory(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	fs, err := ObserveFilesystem(dir)
	if err == nil || fs.AvailableBytes() != nil || fs.ProjectSnapshot(wal.CommitOutcome{}, true).Ready {
		t.Fatalf("closed directory observation = %+v, %v", fs, err)
	}
}
