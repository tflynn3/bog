package wal

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"syscall"
)

// CheckStorage exercises the filesystem operations needed for writable
// recovery and commit, without opening or modifying any authoritative files.
func CheckStorage(path string) error {
	return checkStorage(path, renameNoReplace)
}

func checkStorage(path string, noReplace func(*os.File, string, string) error) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("check storage in %q: %w", path, err)
		}
	}()
	locked, err := openLockedDirectory(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, locked.close()) }()
	parent, err := openDataDirectoryParent(locked.dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeStorageHandle("data directory parent", parent)) }()

	probeErr := checkStorageFiles(locked, noReplace)
	return errors.Join(probeErr, syncDataDirectoryParent(parent))
}

func checkStorageFiles(locked lockedDirectory, noReplace func(*os.File, string, string) error) (err error) {
	scratch := storageScratch{root: locked.root}
	defer func() {
		if len(scratch.files) > 0 {
			err = errors.Join(err, scratch.cleanup(), storageOperationError("sync scratch cleanup in data directory", locked.dir.Sync()))
		}
	}()
	source, err := scratch.create("Bog storage check\n")
	if err != nil {
		return err
	}
	target, err := scratch.create("")
	if err != nil {
		return err
	}
	occupied, err := scratch.create("")
	if err != nil {
		return err
	}

	const replaceOp = "atomic replace"
	if err := locked.root.Rename(source.name, target.name); err != nil {
		return storageOperationError(replaceOp, err)
	}
	if err := scratch.verifyMove(source.name, target.name, source.info); err != nil {
		return storageOperationError(replaceOp, err)
	}

	const occupiedOp = "renameat2(RENAME_NOREPLACE) to occupied target"
	if err := noReplace(locked.dir, target.name, occupied.name); err == nil {
		return fmt.Errorf("%s: unsupported filesystem operation: occupied scratch target was accepted; use compatible local storage", occupiedOp)
	} else if !errors.Is(err, os.ErrExist) {
		return storageOperationError(occupiedOp, err)
	}
	if err := errors.Join(scratch.verifyEntry(target.name, source.info), scratch.verifyEntry(occupied.name, occupied.info)); err != nil {
		return storageOperationError(occupiedOp, err)
	}

	// Atomic replacement vacated the original source name.
	const absentOp = "renameat2(RENAME_NOREPLACE) to absent target"
	if err := noReplace(locked.dir, target.name, source.name); err != nil {
		return storageOperationError(absentOp, err)
	}
	if err := scratch.verifyMove(target.name, source.name, source.info); err != nil {
		return storageOperationError(absentOp, err)
	}
	return storageOperationError("sync data directory", locked.dir.Sync())
}

type storageProbeFile struct {
	name string
	file *os.File
	info os.FileInfo
}

type storageScratch struct {
	root  *os.Root
	files []*storageProbeFile
}

func (s *storageScratch) create(payload string) (*storageProbeFile, error) {
	var id [stageIDSize]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, storageOperationError("generate scratch file name", err)
	}
	name := ".bog-storage-check-" + hex.EncodeToString(id[:])
	f, err := s.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, storageOperationError("write data directory", err)
	}
	// Retain the descriptor so an unlinked scratch inode cannot be reused
	// before cleanup checks the identity of the entries it removes.
	probe := &storageProbeFile{name: name, file: f}
	s.files = append(s.files, probe)
	probe.info, err = f.Stat()
	if err != nil {
		return nil, storageOperationError("stat scratch file", err)
	}
	if payload != "" {
		if err := writeAll(f, []byte(payload)); err != nil {
			return nil, storageOperationError("write scratch file", err)
		}
		if err := f.Sync(); err != nil {
			return nil, storageOperationError("sync scratch file", err)
		}
	}
	return probe, nil
}

func (s *storageScratch) verifyEntry(name string, want os.FileInfo) error {
	info, err := s.root.Lstat(name)
	if err != nil {
		return err
	}
	if !os.SameFile(info, want) {
		return fmt.Errorf("unexpected inode at scratch name %q", name)
	}
	return nil
}

func (s *storageScratch) verifyMove(old, new string, want os.FileInfo) error {
	if err := s.verifyEntry(new, want); err != nil {
		return err
	}
	if _, err := s.root.Lstat(old); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return fmt.Errorf("scratch source %q still exists after rename", old)
	}
	return nil
}

func (s *storageScratch) cleanup() error {
	var err error
	for _, probe := range s.files {
		if removeErr := s.remove(probe.name); removeErr != nil {
			err = errors.Join(err, storageOperationError("clean up scratch file "+probe.name, removeErr))
		}
	}
	for _, probe := range s.files {
		err = errors.Join(err, closeStorageHandle("scratch file "+probe.name, probe.file))
	}
	return err
}

func (s *storageScratch) remove(name string) error {
	info, err := s.root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	// Renames move the inodes among these names. Only remove an inode
	// created by this check, including after an unexpected rename result.
	for _, probe := range s.files {
		if (probe.info == nil && probe.name == name) || (probe.info != nil && os.SameFile(info, probe.info)) {
			return s.root.Remove(name)
		}
	}
	return errors.New("scratch name refers to an unowned entry")
}

func storageOperationError(op string, err error) error {
	if err == nil {
		return nil
	}
	var advice string
	switch {
	case errors.Is(err, syscall.EOPNOTSUPP), errors.Is(err, syscall.ENOSYS), errors.Is(err, syscall.EINVAL), errors.Is(err, syscall.EXDEV):
		return fmt.Errorf("%s: unsupported filesystem operation: %w; use compatible local storage", op, err)
	case errors.Is(err, syscall.EROFS):
		advice = "use writable local storage"
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
		advice = "free space on the data filesystem and retry"
	case errors.Is(err, os.ErrPermission) && op == "write data directory":
		advice = "grant the service user write and search access to the data directory"
	case errors.Is(err, os.ErrPermission):
		advice = "check the service user's access to the data directory and its parent"
	case errors.Is(err, os.ErrNotExist) && op == "open data directory":
		advice = "create the service-owned data directory or correct -data-dir"
	default:
		advice = "check the data filesystem and retry"
	}
	return fmt.Errorf("%s: %w; %s", op, err, advice)
}
