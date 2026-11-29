package wal

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"bog/internal/store"
)

func TestStartupWALPublicationFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, reason, step string
		cause              error
		failClose          bool
	}{
		{"missing syscall", "unsupported_filesystem_operation", "Use local storage that supports renameat2(RENAME_NOREPLACE).", syscall.ENOSYS, false},
		{"unsupported flag", "unsupported_filesystem_operation", "Use local storage that supports renameat2(RENAME_NOREPLACE).", syscall.EINVAL, false},
		{"unsupported filesystem", "unsupported_filesystem_operation", "Use local storage that supports renameat2(RENAME_NOREPLACE).", syscall.EOPNOTSUPP, false},
		{"disk full", "insufficient_space", "Free space on the data filesystem and retry. Verify local storage supports renameat2(RENAME_NOREPLACE).", syscall.ENOSPC, false},
		{"I/O failure with cleanup error", "storage_check_failed", "Check the data filesystem and retry. Verify local storage supports renameat2(RENAME_NOREPLACE).", syscall.EIO, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			var stage string
			_, err := OpenRuntime(dir, func(l *Log) error {
				f, err := l.bootstrapWAL(func(d *os.File, old, new string) error {
					stage = old
					if tc.failClose {
						testCloseStartupHandle(t, d)
					}
					return tc.cause
				})
				if f != nil {
					testCloseStartupHandle(t, f)
				}
				return err
			})
			requireStorageCheckFailure(t, err, tc.reason, "publish_bootstrap_wal", tc.step)
			if !strings.Contains(err.Error(), "publish bootstrap WAL with renameat2(RENAME_NOREPLACE)") || !errors.Is(err, tc.cause) {
				t.Fatalf("publication error = %v, want syscall and wrapped %v", err, tc.cause)
			}
			if tc.failClose && !errors.Is(err, os.ErrClosed) {
				t.Errorf("publication error = %v, want cleanup failure", err)
			}
			requireStorageCheckEntries(t, dir, stage)
			requireStartupWALRetry(t, dir)
		})
	}
}

func TestStartupWALPreservesNoReplaceWinner(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	locked, err := openLockedDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := locked.close(); err != nil {
			t.Error(err)
		}
	})
	l := &Log{dir: locked.dir, root: locked.root}
	var winner os.FileInfo
	f, err := l.bootstrapWAL(func(d *os.File, old, new string) error {
		path := filepath.Join(dir, new)
		if err := os.WriteFile(path, []byte(magic), 0600); err != nil {
			return err
		}
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		winner = info
		return renameNoReplace(d, old, new)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer testCloseStartupHandle(t, f)
	got, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if winner == nil || !os.SameFile(got, winner) {
		t.Fatal("bootstrap did not open the no-replace winner")
	}
	requireStorageCheckEntries(t, dir, walName)
}

type startupSyncErrorFile struct{ recoveryFile }

func (startupSyncErrorFile) Sync() error { return syscall.EIO }

func TestStartupCommitReportsFailedStage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, operation, label string
		cause                  error
		dirSyncs               int
		uncertain              bool
	}{
		{"WAL sync", "sync_bootstrap_wal", "sync bootstrap WAL", syscall.EIO, 0, false},
		{"WAL entry sync", "sync_bootstrap_wal", "sync bootstrap WAL entry", syscall.EIO, 1, false},
		{"marker preparation", "prepare_commit_marker", "prepare commit marker", syscall.EBADF, 1, false},
		{"marker rename", "rename_commit_marker", "rename commit marker", syscall.EISDIR, 1, true},
		{"marker directory sync", "sync_commit_marker_directory", "sync data directory after commit marker rename", syscall.EIO, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			marker := filepath.Join(dir, markerName)
			syncs := 0
			_, err := OpenRuntime(dir, func(l *Log) error {
				f, err := l.openWAL()
				if err != nil {
					return err
				}
				var input recoveryFile = f
				syncDir := l.syncDir
				l.syncDir = func() error {
					syncs++
					if (tc.name == "WAL entry sync" && syncs == 1) || (tc.name == "marker directory sync" && syncs == 2) {
						return syscall.EIO
					}
					return syncDir()
				}
				switch tc.name {
				case "WAL sync":
					input = startupSyncErrorFile{f}
				case "marker preparation":
					// Break only the descriptor used by staging. The owner
					// still holds the original directory open and locked.
					other, err := l.root.Open(".")
					if err != nil {
						return errors.Join(err, f.Close())
					}
					if err := other.Close(); err != nil {
						return errors.Join(err, f.Close())
					}
					l.dir = other
				case "marker rename":
					if err := os.Mkdir(marker, 0700); err != nil {
						return errors.Join(err, f.Close())
					}
				}
				return errors.Join(l.initializeCommit(input, int64(len(magic))), f.Close())
			})
			requireStorageCheckFailure(t, err, "storage_check_failed", tc.operation, "Check the data filesystem and retry.")
			// A file-to-directory rename can report EISDIR or EEXIST.
			causeMatches := errors.Is(err, tc.cause) || (tc.operation == "rename_commit_marker" && errors.Is(err, syscall.EEXIST))
			if !strings.Contains(err.Error(), tc.label) || !causeMatches || errors.Is(err, ErrUncertain) != tc.uncertain {
				t.Fatalf("commit initialization = %v, want %s / %v / uncertain=%t", err, tc.label, tc.cause, tc.uncertain)
			}
			if syncs != tc.dirSyncs {
				t.Errorf("directory sync calls = %d, want %d", syncs, tc.dirSyncs)
			}
			switch tc.name {
			case "marker rename":
				if err := os.Remove(marker); err != nil {
					t.Fatal(err)
				}
			case "marker directory sync":
				// The rename happened before the failed sync.
				requireStorageCheckEntries(t, dir, walName, markerName)
			default:
				requireStorageCheckEntries(t, dir, walName)
			}
			requireStartupWALRetry(t, dir)
		})
	}
}

func TestStartupReportsParentSyncFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer testCloseStartupHandle(t, d)
	parent, err := openDataDirectoryParent(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := closeDataDirectoryParent(parent); err != nil {
		t.Fatal(err)
	}
	err = syncDataDirectoryParent(parent)
	requireStorageCheckFailure(t, err, "storage_check_failed", "sync_data_directory_parent", "Check the data filesystem and retry.")
	if !errors.Is(err, os.ErrClosed) || !strings.Contains(err.Error(), "sync data directory parent") {
		t.Fatalf("parent sync = %v, want wrapped closed descriptor", err)
	}
}

func TestStartupPreparationKeepsPrimaryFailure(t *testing.T) {
	t.Parallel()
	// writeStaged reports the operation error followed by close and remove
	// errors. The corrective action should reflect the first failure.
	pathErr := &os.PathError{Op: "write", Path: "staged", Err: syscall.ENOSPC}
	err := storageOperationError(opPrepareBootstrapWAL, "prepare bootstrap WAL",
		errors.Join(errors.Join(pathErr, os.ErrClosed), syscall.EOPNOTSUPP))
	requireStorageCheckFailure(t, err, "insufficient_space", "prepare_bootstrap_wal", "Free space on the data filesystem and retry.")
	var got *os.PathError
	if !errors.As(err, &got) || got != pathErr || !errors.Is(err, syscall.ENOSPC) ||
		!errors.Is(err, os.ErrClosed) || !errors.Is(err, syscall.EOPNOTSUPP) {
		t.Fatalf("preparation error = %v, want original path and cleanup errors", err)
	}
}

func TestStartupPreservesInvalidExistingWAL(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, file, content, diagnostic string
		mode                            os.FileMode
	}{
		{"missing WAL", markerName, "marker", "commit marker without WAL", 0600},
		{"missing marker", walName, magic + "extra", "missing commit marker for populated WAL", 0600},
		{"bad magic", walName, strings.Repeat("x", len(magic)), "invalid WAL magic", 0600},
		{"unsafe WAL", walName, magic, "unsafe ownership, permissions, or link count", 0620},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, []byte(tc.content), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			l, err := Open(dir, &store.Store{})
			if l != nil {
				closeLog(t, l)
			}
			var failure *StorageCheckError
			if err == nil || !strings.Contains(err.Error(), tc.diagnostic) || errors.As(err, &failure) {
				t.Fatalf("open = %v, want existing authority failure %q", err, tc.diagnostic)
			}
			requireStorageCheckEntries(t, dir, tc.file)
			data, err := os.ReadFile(path)
			if err != nil || string(data) != tc.content {
				t.Fatalf("existing %s = %q, %v", tc.file, data, err)
			}
		})
	}
}

func requireStartupWALRetry(t *testing.T, dir string) {
	t.Helper()
	l, err := Open(dir, &store.Store{})
	if err != nil {
		t.Fatalf("retry after startup failure: %v", err)
	}
	closeLog(t, l)
	requireStorageCheckEntries(t, dir, walName, markerName)
}

func testCloseStartupHandle(t *testing.T, closer io.Closer) {
	t.Helper()
	if err := closer.Close(); err != nil {
		t.Error(err)
	}
}
