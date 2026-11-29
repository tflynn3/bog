package wal

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
)

// StorageCheckError describes a failed storage operation during preflight or
// startup. Its metadata is stable across paths and filesystems. The wrapped
// error retains syscall and path details for diagnostics.
type StorageCheckError struct {
	Reason    string
	Operation string
	NextStep  string
	err       error
}

func (e *StorageCheckError) Error() string { return e.err.Error() }
func (e *StorageCheckError) Unwrap() error { return e.err }

const (
	opOpenDataDirectory       = "open_data_directory"
	opOpenDataDirectoryParent = "open_data_directory_parent"
	opLockDataDirectory       = "lock_data_directory"
	opWriteDataDirectory      = "write_data_directory"
	opOpenExistingWAL         = "open_existing_wal"
	opOpenCommitMarker        = "open_commit_marker"

	opPrepareBootstrapWAL       = "prepare_bootstrap_wal"
	opPublishBootstrapWAL       = "publish_bootstrap_wal"
	opSyncBootstrapWAL          = "sync_bootstrap_wal"
	opPrepareCommitMarker       = "prepare_commit_marker"
	opRenameCommitMarker        = "rename_commit_marker"
	opSyncCommitMarkerDirectory = "sync_commit_marker_directory"

	noReplaceOperation = "renameat2(RENAME_NOREPLACE)"
)

// CheckStorage exercises the filesystem operations needed for writable
// recovery and commit, without opening or modifying any authoritative files.
// On failure, errors.As finds the first StorageCheckError, with the probe
// failure preceding any errors from subsequent syncs or cleanup.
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
	defer func() { err = errors.Join(err, closeDataDirectoryParent(parent)) }()

	probeErr := checkStorageFiles(locked, noReplace)
	return errors.Join(probeErr, syncDataDirectoryParent(parent))
}

func checkStorageFiles(locked lockedDirectory, noReplace func(*os.File, string, string) error) (err error) {
	scratch := storageScratch{root: locked.root}
	defer func() {
		if len(scratch.files) > 0 {
			cleanupErr := scratch.cleanup()
			syncErr := storageOperationError("sync_scratch_cleanup", "sync scratch cleanup in data directory", locked.dir.Sync())
			err = errors.Join(err, cleanupErr, syncErr)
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
		return storageOperationError("atomic_replace", replaceOp, err)
	}
	if err := scratch.verifyMove(source.name, target.name, source.info); err != nil {
		return storageOperationError("atomic_replace", replaceOp, err)
	}

	const occupiedOp, occupiedLabel = "rename_no_replace_occupied", noReplaceOperation + " to occupied target"
	if err := noReplace(locked.dir, target.name, occupied.name); err == nil {
		return unsupportedStorageOperation(occupiedOp, occupiedLabel, errors.New("occupied scratch target was accepted"))
	} else if !errors.Is(err, os.ErrExist) {
		return storageOperationError(occupiedOp, occupiedLabel, err)
	}
	if err := errors.Join(scratch.verifyEntry(target.name, source.info), scratch.verifyEntry(occupied.name, occupied.info)); err != nil {
		return storageOperationError(occupiedOp, occupiedLabel, err)
	}

	// Atomic replacement vacated the original source name.
	const absentOp, absentLabel = "rename_no_replace_absent", noReplaceOperation + " to absent target"
	if err := noReplace(locked.dir, target.name, source.name); err != nil {
		return storageOperationError(absentOp, absentLabel, err)
	}
	if err := scratch.verifyMove(target.name, source.name, source.info); err != nil {
		return storageOperationError(absentOp, absentLabel, err)
	}
	return storageOperationError("sync_data_directory", "sync data directory", locked.dir.Sync())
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
		return nil, storageOperationError("generate_scratch_file_name", "generate scratch file name", err)
	}
	name := ".bog-storage-check-" + hex.EncodeToString(id[:])
	f, err := s.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, storageOperationError(opWriteDataDirectory, "write data directory", err)
	}
	// Retain the descriptor so an unlinked scratch inode cannot be reused
	// before cleanup checks the identity of the entries it removes.
	probe := &storageProbeFile{name: name, file: f}
	s.files = append(s.files, probe)
	probe.info, err = f.Stat()
	if err != nil {
		return nil, storageOperationError("stat_scratch_file", "stat scratch file", err)
	}
	if payload != "" {
		if err := writeAll(f, []byte(payload)); err != nil {
			return nil, storageOperationError("write_scratch_file", "write scratch file", err)
		}
		if err := f.Sync(); err != nil {
			return nil, storageOperationError("sync_scratch_file", "sync scratch file", err)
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
			err = errors.Join(err, storageOperationError("remove_scratch_file", "clean up scratch file "+probe.name, removeErr))
		}
	}
	for _, probe := range s.files {
		err = errors.Join(err, closeStorageHandle("close_scratch_file", "scratch file "+probe.name, probe.file))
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

// openRegular can also fail while validating or closing an opened file.
// Only a permission denial from openat itself calls for restoring access.
func existingStorageFileOpenError(operation, label string, err error) error {
	if pathErr, ok := err.(*os.PathError); ok && pathErr.Op == "openat" && errors.Is(pathErr.Err, os.ErrPermission) {
		return storageOperationError(operation, label, err)
	}
	return err
}

func storageOperationError(operation, label string, err error) error {
	if err == nil {
		return nil
	}
	cause := primaryStorageError(err)
	failure := &StorageCheckError{Operation: operation}
	switch {
	case operation == opLockDataDirectory && errors.Is(cause, syscall.EWOULDBLOCK):
		failure.Reason = "directory_locked"
		failure.NextStep = "Stop the Bog process using this directory and retry."
		failure.err = fmt.Errorf("%s: data directory is locked: %w; stop the process using it and retry", label, err)
		return failure
	case errors.Is(cause, syscall.EOPNOTSUPP), errors.Is(cause, syscall.ENOSYS), errors.Is(cause, syscall.EINVAL), errors.Is(cause, syscall.EXDEV):
		return unsupportedStorageOperation(operation, label, err)
	case errors.Is(cause, syscall.EROFS):
		failure.Reason = "read_only_filesystem"
		failure.NextStep = "Use writable local storage."
	case errors.Is(cause, syscall.ENOSPC), errors.Is(cause, syscall.EDQUOT):
		failure.Reason = "insufficient_space"
		failure.NextStep = "Free space on the data filesystem and retry."
	case errors.Is(cause, os.ErrPermission) && operation == opOpenExistingWAL:
		failure.Reason = "storage_file_access_denied"
		failure.NextStep = "Restore owner read and write access on bog.wal, then retry."
	case errors.Is(cause, os.ErrPermission) && operation == opOpenCommitMarker:
		failure.Reason = "storage_file_access_denied"
		failure.NextStep = "Restore owner read access on bog.commit, then retry."
	case errors.Is(cause, os.ErrPermission) && operation == opOpenDataDirectoryParent:
		failure.Reason = "parent_access_denied"
		failure.NextStep = "Grant the service user read and search access to the parent directory and retry."
	case errors.Is(cause, os.ErrPermission) && (operation == opWriteDataDirectory ||
		operation == opPrepareBootstrapWAL || operation == opPublishBootstrapWAL ||
		operation == opPrepareCommitMarker || operation == opRenameCommitMarker):
		failure.Reason = "data_directory_access_denied"
		failure.NextStep = "Grant the service user write and search access to the data directory and retry."
	case errors.Is(cause, os.ErrPermission):
		failure.Reason = "access_denied"
		failure.NextStep = "Check the service user's access to the data directory and its parent."
	case errors.Is(cause, os.ErrNotExist) && operation == opOpenDataDirectory:
		failure.Reason = "data_directory_not_found"
		failure.NextStep = "Create the service-owned data directory or correct -data-dir."
	default:
		failure.Reason = "storage_check_failed"
		failure.NextStep = "Check the data filesystem and retry."
	}
	advice := strings.ToLower(failure.NextStep[:1]) + strings.TrimSuffix(failure.NextStep[1:], ".")
	failure.err = fmt.Errorf("%s: %w; %s", label, err, advice)
	if operation == opPublishBootstrapWAL {
		failure.NextStep += " Verify local storage supports " + noReplaceOperation + "."
	}
	return failure
}

// Staging reports the original failure before cleanup errors. Commit can also
// put an uncertainty sentinel before the underlying operation failure.
func primaryStorageError(err error) error {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if cause != ErrUncertain {
				return primaryStorageError(cause)
			}
		}
	}
	return err
}

func unsupportedStorageOperation(operation, label string, err error) error {
	nextStep := "Use compatible local storage."
	if operation == opPublishBootstrapWAL {
		nextStep = "Use local storage that supports " + noReplaceOperation + "."
	}
	return &StorageCheckError{
		Reason:    "unsupported_filesystem_operation",
		Operation: operation,
		NextStep:  nextStep,
		err:       fmt.Errorf("%s: unsupported filesystem operation: %w; use compatible local storage", label, err),
	}
}
