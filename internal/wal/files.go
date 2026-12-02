package wal

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime/trace"
	"syscall"
)

const (
	markerMagic       = "BOGCMT01"
	markerSize        = 24
	walStagePrefix    = ".bog-wal-init-"
	markerStagePrefix = ".bog-commit-"
	stageIDSize       = 16
)

func openRegular(dir *os.File, name string, flags int) (*os.File, error) {
	fd, err := openat(int(dir.Fd()), name, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, errors.Join(fmt.Errorf("%s is not a regular file", name), f.Close())
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || st.Nlink != 1 ||
		st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return nil, errors.Join(fmt.Errorf("%s has unsafe ownership, permissions, or link count", name), f.Close())
	}
	return f, nil
}

// openParent resolves the parent of the pinned directory, even when the path
// used to open that directory was "." or a symlink.
func openParent(dir *os.File) (*os.File, error) {
	fd, err := openat(int(dir.Fd()), "..", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "data directory parent"), nil
}

func (l *Log) removeStage(name string) error {
	return removeStage(l.root, name)
}

func removeStage(root *os.Root, name string) error {
	if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove WAL staging entry: %w", err)
	}
	return nil
}

// writeStaged closes and syncs a new file before its name can be installed.
func (l *Log) writeStaged(prefix string, data []byte) (string, error) {
	name, f, err := l.prepareStaged(prefix, data)
	if err != nil {
		return "", err
	}
	return l.syncStaged(name, f)
}

func (l *Log) prepareStaged(prefix string, data []byte) (string, *os.File, error) {
	var id [stageIDSize]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", nil, err
	}
	name := prefix + hex.EncodeToString(id[:])
	f, err := openRegular(l.dir, name, os.O_CREATE|os.O_EXCL|os.O_WRONLY)
	if err != nil {
		if pathErr, ok := err.(*os.PathError); !ok || pathErr.Op != "openat" {
			err = errors.Join(err, l.removeStage(name))
		}
		return "", nil, err
	}
	// Apply the final mode to the new inode even under a restrictive umask.
	// Existing authoritative files never go through this path.
	err = f.Chmod(0600)
	if err == nil {
		err = writeAll(f, data)
	}
	if err != nil {
		return "", nil, errors.Join(err, f.Close(), l.removeStage(name))
	}
	return name, f, nil
}

func (l *Log) syncStaged(name string, f *os.File) (string, error) {
	err := f.Sync()
	if err = errors.Join(err, f.Close()); err != nil {
		return "", errors.Join(err, l.removeStage(name))
	}
	return name, nil
}

// commit runs after a WAL sync. Once rename has been attempted, the caller
// must stop on error and let recovery determine which marker is authoritative.
func (l *Log) commit(offset int64) (string, error) {
	b := commitMarker(offset)
	return l.commitRecord(markerName, b[:])
}

func commitMarker(offset int64) [markerSize]byte {
	var b [markerSize]byte
	copy(b[:], markerMagic)
	binary.LittleEndian.PutUint64(b[8:16], uint64(offset))
	binary.LittleEndian.PutUint64(b[16:], ^uint64(offset))

	return b
}

func (l *Log) commitRecord(target string, data []byte) (string, error) {
	return l.commitRecordWithPrepare(target, data, nil)
}

func (l *Log) commitRecordWithPrepare(target string, data []byte, prepare func() error) (string, error) {
	name, err := l.writeStaged(markerStagePrefix, data)
	if err != nil {
		return "marker_preparation", err
	}
	if prepare != nil {
		if err := prepare(); err != nil {
			return "selection_preparation", errors.Join(err, l.removeStage(name))
		}
	}
	return l.installCommitRecord(name, target)
}

func (l *Log) installCommitRecord(name, target string) (string, error) {
	region := trace.StartRegion(context.Background(), "wal.authority-rename")
	err := l.root.Rename(name, target)
	region.End()
	if err != nil {
		return "marker_rename", errors.Join(ErrUncertain, err)
	}
	region = trace.StartRegion(context.Background(), "wal.directory-sync")
	err = l.syncDir()
	region.End()
	if err != nil {
		return "marker_sync", errors.Join(ErrUncertain, err)
	}
	return "", nil
}
