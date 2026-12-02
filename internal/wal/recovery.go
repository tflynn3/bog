package wal

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"

	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	walName    = "bog.wal"
	markerName = "bog.commit"
)

// Open takes ownership of the pinned directory for the lifetime of the Log.
// Recovery builds private state and installs it only after all disk work succeeds.
func Open(dir string, s *store.Store) (_ *Log, err error) {
	if s == nil {
		return nil, errors.New("WAL requires a store")
	}
	return openOwner(dir, s, nil, func(l *Log) error {
		if _, err := l.root.Lstat(AuthorityName); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return errors.New("retained writable authority requires checkpoint-aware recovery")
		}
		if err := checkUnselected(l.root); err != nil {
			return err
		}
		if err := rejectRestoreImage(l.root); err != nil {
			return err
		}
		return l.OpenOrdinary(nil)
	})
}

// OpenRuntime holds the owner lock through recovery and until Close. The
// callback must install one writable file before returning successfully.
func OpenRuntime(dir string, recover func(*Log) error) (*Log, error) {
	return OpenRuntimeWithProjector(dir, nil, recover)
}

// OpenRuntimeWithProjector installs the event projection before recovery.
// The policy stays fixed for the lifetime of the WAL owner.
func OpenRuntimeWithProjector(dir string, projector *ingest.EventProjector, recover func(*Log) error) (*Log, error) {
	return openOwner(dir, nil, projector, recover)
}

func openOwner(dir string, s *store.Store, projector *ingest.EventProjector, recover func(*Log) error) (_ *Log, err error) {
	locked, err := openLockedDirectory(dir)
	if err != nil {
		return nil, err
	}
	return recoverOwner(locked, s, projector, recover)
}

func recoverOwner(locked lockedDirectory, s *store.Store, projector *ingest.EventProjector, recover func(*Log) error) (_ *Log, err error) {
	defer func() {
		if err != nil {
			err = errors.Join(err, locked.close())
		}
	}()
	if err := syncOwnerParent(locked.dir); err != nil {
		return nil, err
	}
	l := &Log{s: s, root: locked.root, dir: locked.dir, syncDir: locked.dir.Sync, projector: projector}
	if err := recover(l); err != nil {
		return nil, errors.Join(fmt.Errorf("recover storage on filesystem %#x: %w", locked.fsType, err), l.closeFiles())
	}
	if l.f == nil {
		return nil, errors.Join(errors.New("missing writable WAL after recovery"), l.closeFiles())
	}
	// Transfer both directory handles and the lock to the recovered Log.
	return l, nil
}

func syncOwnerParent(dir *os.File) error {
	parent, err := openDataDirectoryParent(dir)
	if err != nil {
		return err
	}
	return errors.Join(syncDataDirectoryParent(parent), closeDataDirectoryParent(parent))
}

type lockedDirectory struct {
	root   *os.Root
	dir    *os.File
	fsType int64
}

// close releases the root and then closes the descriptor holding the lock.
func (d lockedDirectory) close() error {
	return errors.Join(closeDataDirectoryRoot(d.root), closeStorageHandle("close_locked_data_directory", "locked data directory", d.dir))
}

// openLockedDirectory transfers both handles and the inode lock on success.
// On failure it closes every handle it opened.
func openLockedDirectory(dir string) (_ lockedDirectory, err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return lockedDirectory{}, storageOperationError(opOpenDataDirectory, "open data directory", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, closeDataDirectoryRoot(root))
		}
	}()
	d, err := root.Open(".")
	if err != nil {
		return lockedDirectory{}, storageOperationError("open_pinned_data_directory", "open pinned data directory", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, closeStorageHandle("close_pinned_data_directory", "pinned data directory", d))
		}
	}()

	info, err := d.Stat()
	if err != nil {
		return lockedDirectory{}, storageOperationError("stat_pinned_data_directory", "stat pinned data directory", err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return lockedDirectory{}, &StorageCheckError{
			Reason:    "unsafe_data_directory",
			Operation: "validate_data_directory",
			NextStep:  "Set the data directory owner to the service user and remove group and world write permissions.",
			err:       errors.New("data directory must be owned by the service user and not group- or world-writable"),
		}
	}
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(int(d.Fd()), &fs); err != nil {
		return lockedDirectory{}, storageOperationError("probe_data_filesystem", "probe pinned data filesystem", err)
	}
	// Lock the pinned directory inode so replacing a pathname cannot bypass it.
	if err := syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		label := fmt.Sprintf("lock data directory on filesystem %#x", fs.Type)
		return lockedDirectory{}, storageOperationError(opLockDataDirectory, label, err)
	}
	return lockedDirectory{root: root, dir: d, fsType: int64(fs.Type)}, nil
}

// openDataDirectoryParent pins the immediate parent of the locked directory.
func openDataDirectoryParent(dir *os.File) (*os.File, error) {
	parent, err := openParent(dir)
	if err != nil {
		return nil, storageOperationError(opOpenDataDirectoryParent, "open data directory parent", err)
	}
	return parent, nil
}

func syncDataDirectoryParent(parent *os.File) error {
	return storageOperationError("sync_data_directory_parent", "sync data directory parent", parent.Sync())
}

func closeDataDirectoryParent(parent *os.File) error {
	return closeStorageHandle("close_data_directory_parent", "data directory parent", parent)
}

func closeDataDirectoryRoot(root *os.Root) error {
	return closeStorageHandle("close_data_directory_root", "data directory root", root)
}

func closeStorageHandle(operation, name string, handle io.Closer) error {
	return storageOperationError(operation, "close "+name, handle.Close())
}

// Directory returns the borrowed handles held for the owner's lifetime.
func (l *Log) Directory() (*os.Root, *os.File) { return l.root, l.dir }

// OpenOrdinary recovers the ordinary WAL during initialization. check can
// validate an existing checkpoint against the committed file before truncation.
func (l *Log) OpenOrdinary(check func(*os.File, int64, uint64) error) (err error) {
	f, err := l.openWAL()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock WAL: %w", err)
	}
	capture, err := openCaptureFile(l.dir, f, walName)
	if err != nil {
		return err
	}
	if l.s == nil {
		capture.search = new(frameSearch)
	}
	// Recovery is private until openOwner returns.
	l.captures = capture
	defer func() {
		if err != nil {
			l.captures, l.frames, l.bounds = nil, nil, frameBounds{}
			err = errors.Join(err, capture.release())
		}
	}()
	if err := l.recoverOrdinary(f, check); err != nil {
		return err
	}
	l.f = f
	return nil
}

func rejectRestoreImage(root *os.Root) error {
	// These names are reserved by the v1 backup format. A checkpoint alone
	// can coexist with a complete legacy WAL and is not a restore indicator.
	for _, name := range []string{"bog.backup", "bog.wal.tail"} {
		if _, err := root.Lstat(name); err == nil {
			return fmt.Errorf("found %s: backup/restore image requires checkpoint-aware recovery; use a restore-capable Bog reader", name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect restore entry %s: %w", name, err)
		}
	}
	return nil
}

func (l *Log) openWAL() (*os.File, error) {
	f, err := openRegular(l.dir, walName, os.O_RDWR)
	if !errors.Is(err, os.ErrNotExist) {
		return f, existingStorageFileOpenError(opOpenExistingWAL, "open existing WAL", err)
	}
	// A marker without a WAL cannot be recovered by bootstrapping a new WAL.
	if _, err := l.root.Lstat(markerName); err == nil {
		return nil, errors.New("commit marker without WAL")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// With neither authoritative name present, every staging file is orphaned.
	if err := l.cleanOrphans(); err != nil {
		return nil, storageOperationError(opPrepareBootstrapWAL, "prepare bootstrap WAL (clean up staging files)", err)
	}
	return l.bootstrapWAL(renameNoReplace)
}

func (l *Log) bootstrapWAL(noReplace func(*os.File, string, string) error) (*os.File, error) {
	name, err := l.writeStaged(walStagePrefix, []byte(magic))
	if err != nil {
		return nil, storageOperationError(opPrepareBootstrapWAL, "prepare bootstrap WAL", err)
	}
	if err := noReplace(l.dir, name, walName); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return nil, storageOperationError(opPublishBootstrapWAL, "publish bootstrap WAL with "+noReplaceOperation, err)
		}
		if err := l.removeStage(name); err != nil {
			return nil, err
		}
	}
	return openRegular(l.dir, walName, os.O_RDWR)
}

type recoveryFile interface {
	file
	io.ReaderAt
	Stat() (os.FileInfo, error)
}

func (l *Log) recoverOrdinary(f recoveryFile, check func(*os.File, int64, uint64) error) error {
	size, end, hasMarker, err := ordinaryBounds(l.dir, f)
	if err != nil {
		return err
	}
	var builder *store.RecoveryBuilder
	if l.s != nil {
		builder = store.NewRecoveryBuilder()
	}
	next, err := l.scanRecovery(f, int64(len(magic)), end, 0, builder)
	if err != nil {
		return err
	}
	if check != nil {
		if err := check(f.(*os.File), end, next); err != nil {
			return err
		}
	}
	if err := finishReplay(f, size, end); err != nil {
		return err
	}
	if err := l.cleanOrphans(); err != nil {
		return err
	}
	if !hasMarker {
		if err := l.initializeCommit(f, end); err != nil {
			return err
		}
	} else if err := l.syncDir(); err != nil {
		return fmt.Errorf("sync recovered data directory: %w", err)
	}
	if builder != nil {
		builder.Install(l.s)
	}
	l.offset = end
	l.committed = captureBoundary{end: end, nextOrdinal: next}
	return nil
}

func (l *Log) initializeCommit(f recoveryFile, end int64) error {
	if err := f.Sync(); err != nil {
		return storageOperationError(opSyncBootstrapWAL, "sync bootstrap WAL", err)
	}
	if err := l.syncDir(); err != nil {
		return storageOperationError(opSyncBootstrapWAL, "sync bootstrap WAL entry", err)
	}
	stage, err := l.commit(end)
	switch stage {
	case "marker_preparation":
		return storageOperationError(opPrepareCommitMarker, "prepare commit marker", err)
	case "marker_rename":
		return storageOperationError(opRenameCommitMarker, "rename commit marker", err)
	case "marker_sync":
		return storageOperationError(opSyncCommitMarkerDirectory, "sync data directory after commit marker rename", err)
	}
	return err
}

func finishReplay(f file, size, end int64) error {
	if size > end {
		if err := f.Truncate(end); err != nil {
			return fmt.Errorf("discard uncommitted WAL suffix: %w", err)
		}
		if err := f.Sync(); err != nil {
			return fmt.Errorf("sync recovered WAL: %w", err)
		}
	}
	if _, err := f.Seek(end, io.SeekStart); err != nil {
		return fmt.Errorf("seek committed WAL boundary: %w", err)
	}
	return nil
}

func (l *Log) scanRecovery(f io.ReaderAt, start, end int64, ordinal uint64, builder *store.RecoveryBuilder) (uint64, error) {
	next := ordinal
	var visit func([]byte) error
	if builder != nil {
		visit = builder.DecodeFrame
	}
	var search *frameSearch
	if l.captures != nil {
		search = l.captures.search
	}
	err := scanFrames(context.Background(), f, start, end, ordinal, visit, func(frame Frame) error {
		next = frame.NextOrdinal
		if l.s == nil && len(l.frames) <= MaxLiveFrames {
			l.addFrame(frame)
		}
		return nil
	}, nil, search)
	return next, err
}

func (l *Log) addFrame(frame Frame) {
	var previous *Frame
	if len(l.frames) != 0 {
		previous = &l.frames[len(l.frames)-1]
	}
	l.bounds.add(frame, previous)
	if l.captures != nil {
		l.captures.times.add(frame, l.frames)
	}
	l.frames = append(l.frames, frame)
}

func ordinaryBounds(dir *os.File, f interface {
	io.ReaderAt
	Stat() (os.FileInfo, error)
}) (size, end int64, hasMarker bool, err error) {
	info, err := f.Stat()
	if err != nil {
		return 0, 0, false, err
	}
	size = info.Size()
	end, hasMarker, err = committedEnd(dir, size)
	if err != nil {
		return 0, 0, false, err
	}
	var header [len(magic)]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return 0, 0, false, fmt.Errorf("read WAL magic: %w", err)
	}
	if string(header[:]) != magic {
		return 0, 0, false, errors.New("invalid WAL magic")
	}
	return size, end, hasMarker, nil
}

func committedEnd(dir *os.File, size int64) (int64, bool, error) {
	marker, err := openRegular(dir, markerName, os.O_RDONLY)
	if errors.Is(err, os.ErrNotExist) {
		if size != int64(len(magic)) {
			return 0, false, errors.New("missing commit marker for populated WAL")
		}
		return size, false, nil
	}
	if err != nil {
		return 0, false, existingStorageFileOpenError(opOpenCommitMarker, "open commit marker", err)
	}
	end, err := readCommitMarker(marker, size)
	return end, true, errors.Join(err, marker.Close())
}

func readCommitMarker(r io.Reader, size int64) (int64, error) {
	b, err := io.ReadAll(io.LimitReader(r, markerSize+1))
	if err != nil {
		return 0, fmt.Errorf("read commit marker: %w", err)
	}
	if len(b) != markerSize || string(b[:8]) != markerMagic ||
		binary.LittleEndian.Uint64(b[16:]) != ^binary.LittleEndian.Uint64(b[8:16]) {
		return 0, errors.New("invalid commit marker")
	}
	end := binary.LittleEndian.Uint64(b[8:16])
	if size < int64(len(magic)) || end < uint64(len(magic)) || end > uint64(size) {
		return 0, errors.New("invalid committed offset")
	}
	return int64(end), nil
}

func (l *Log) cleanOrphans() error {
	// Use a fresh directory stream rooted at the pinned inode. Read a bounded
	// page at a time even when earlier startups left many staging files.
	dir, err := l.root.Open(".")
	if err != nil {
		return err
	}
	err = l.scanOrphans(dir)
	return errors.Join(err, dir.Close())
}

// RecoverStaging durably removes abandoned WAL metadata staging files while
// startup holds the directory lock and before inspecting an exact restore.
func (l *Log) RecoverStaging() error {
	if err := l.cleanOrphans(); err != nil {
		return err
	}
	return l.dir.Sync()
}

func (l *Log) scanOrphans(dir *os.File) error {
	for {
		entries, err := dir.ReadDir(64)
		for _, entry := range entries {
			name := entry.Name()
			if !isStageName(name) {
				continue
			}
			info, err := l.root.Lstat(name)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return fmt.Errorf("inspect staging entry: %w", err)
			}
			st, ok := info.Sys().(*syscall.Stat_t)
			if info.Mode().IsRegular() && ok && st.Uid == uint32(os.Geteuid()) && st.Nlink == 1 {
				if err := l.removeStage(name); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("scan WAL staging entries: %w", err)
		}
	}
}

func isStageName(name string) bool {
	for _, prefix := range []string{walStagePrefix, markerStagePrefix} {
		suffix, ok := strings.CutPrefix(name, prefix)
		if !ok || len(suffix) != stageIDSize*2 {
			continue
		}
		for _, c := range suffix {
			if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
				return false
			}
		}
		return true
	}
	return false
}
