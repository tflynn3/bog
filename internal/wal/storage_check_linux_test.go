package wal

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"bog/internal/store"
)

func TestCheckStoragePreservesExistingEntries(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// These deliberately invalid contents would reject recovery. An orphan
	// with a valid staging name would ordinarily be eligible for reclamation.
	names := []string{walName, markerName, AuthorityName, "bog.checkpoint",
		"bog.backup", "bog.wal.tail", walStagePrefix + strings.Repeat("a", stageIDSize*2),
		".bog-storage-check-" + strings.Repeat("b", stageIDSize*2)}
	before := make(map[string]os.FileInfo, len(names))
	for _, name := range names {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		before[name] = info
	}
	if err := CheckStorage(dir); err != nil {
		t.Fatal(err)
	}
	requireStorageCheckEntries(t, dir, names...)
	for _, name := range names {
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(info, before[name]) || info.Mode() != before[name].Mode() ||
			!info.ModTime().Equal(before[name].ModTime()) || string(content) != name {
			t.Errorf("storage entry %s changed", name)
		}
	}
}

func TestCheckStorageUsesPinnedDirectory(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	dir, moved := filepath.Join(parent, "data"), filepath.Join(parent, "moved")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	renamed := false
	err := checkStorage(dir, func(d *os.File, old, new string) error {
		if !renamed {
			if err := os.Rename(dir, moved); err != nil {
				return err
			}
			if err := os.Mkdir(dir, 0700); err != nil {
				return err
			}
			renamed = true
			// A server opening the inode at its new path must still contend.
			l, err := Open(moved, &store.Store{})
			if l != nil {
				return errors.Join(errors.New("server acquired the preflight's lock"), l.Close())
			}
			if !errors.Is(err, syscall.EWOULDBLOCK) {
				t.Errorf("server lock error = %v, want EWOULDBLOCK", err)
			}
		}
		return renameNoReplace(d, old, new)
	})
	if err != nil {
		t.Fatal(err)
	}
	requireStorageCheckEntries(t, moved)
	requireStorageCheckEntries(t, dir)
	if err := CheckStorage(moved); err != nil {
		t.Fatalf("retry after lock release: %v", err)
	}
}

func TestCheckStorageCleansUpAfterRenameFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		failAt     int
		cause      error
		wantDetail string
	}{
		{"missing syscall", 1, syscall.ENOSYS, "unsupported filesystem operation"},
		{"unsupported flags", 1, syscall.EINVAL, "unsupported filesystem operation"},
		{"unsupported filesystem", 2, syscall.EOPNOTSUPP, "unsupported filesystem operation"},
		{"I/O failure", 2, syscall.EIO, "input/output error"},
		{"ignored no-replace flag", 1, nil, "occupied scratch target was accepted"},
		{"no-op rename", 2, nil, "no such file or directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			calls := 0
			err := checkStorage(dir, func(d *os.File, old, new string) error {
				calls++
				if calls != tc.failAt {
					return renameNoReplace(d, old, new)
				}
				if tc.cause == nil && calls == 1 {
					return syscall.Renameat(int(d.Fd()), old, int(d.Fd()), new)
				}
				return tc.cause
			})
			target := "occupied target"
			if tc.failAt == 2 {
				target = "absent target"
			}
			for _, want := range []string{dir, "renameat2(RENAME_NOREPLACE) to " + target, tc.wantDetail} {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("error = %v, want %q", err, want)
				}
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("error = %v, want wrapped %v", err, tc.cause)
			}
			if strings.Contains(tc.wantDetail, "unsupported") && !strings.Contains(err.Error(), "use compatible local storage") {
				t.Errorf("error lacks local storage guidance: %v", err)
			}
			requireStorageCheckEntries(t, dir)
			if err := CheckStorage(dir); err != nil {
				t.Fatalf("retry after cleanup: %v", err)
			}
		})
	}
}

func TestCheckStorageReportsCleanupFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var foreignName string
	err := checkStorage(dir, func(d *os.File, old, new string) error {
		foreignName = old
		path := filepath.Join(dir, foreignName)
		// Replace an owned scratch inode with a different entry.
		if err := os.Remove(path); err != nil {
			return err
		}
		if err := os.Symlink("foreign", path); err != nil {
			return err
		}
		return syscall.EIO
	})
	if !errors.Is(err, syscall.EIO) || !strings.Contains(err.Error(), "clean up scratch file "+foreignName) {
		t.Fatalf("error = %v, want probe failure and cleanup failure", err)
	}
	requireStorageCheckEntries(t, dir, foreignName)
	if target, err := os.Readlink(filepath.Join(dir, foreignName)); err != nil || target != "foreign" {
		t.Fatalf("foreign entry = %q, %v", target, err)
	}
	if err := CheckStorage(dir); err != nil {
		t.Fatalf("retry after cleanup failure: %v", err)
	}
	requireStorageCheckEntries(t, dir, foreignName)
}

func requireStorageCheckEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(want)
	if !slices.Equal(names, want) {
		t.Fatalf("%s contains %v, want %v", dir, names, want)
	}
}
