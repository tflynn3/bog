//go:build linux

package main

import (
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"bog/internal/wal"
)

const (
	volumeMembershipFile     = "bog.volume-membership"
	volumeMembershipStage    = ".bog-volume-membership.tmp"
	volumeMembershipComplete = "bog.volume-membership.complete"
	maxMembershipBytes       = 64 << 10
)

type volumeIdentity struct {
	Filesystem [2]int32 `json:"filesystem"`
	Inode      uint64   `json:"inode"`
}

type volumeMember struct {
	Path     string         `json:"path"`
	Identity volumeIdentity `json:"identity"`
}

type volumePair struct {
	Original        volumeMember `json:"original"`
	Additional      volumeMember `json:"additional"`
	Cutoff          uint64       `json:"original_next_ordinal"`
	Projects        string       `json:"shared_projects,omitempty"`
	OriginalCatalog string       `json:"original_projects_sha256,omitempty"`
}

type volumeMembership struct {
	Version  int    `json:"version"`
	Role     string `json:"role"`
	Complete bool   `json:"complete"`
	volumePair
}

const (
	originalVolume   = "original"
	additionalVolume = "additional"
)

type lockedVolume struct {
	member volumeMember
	owner  *wal.DirectoryOwner
	root   *os.Root
	dir    *os.File
}

func canonicalVolumePath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func lockVolume(path string) (_ *lockedVolume, err error) {
	return lockVolumeAt(path, path)
}

func lockVolumeAt(path, pinned string) (_ *lockedVolume, err error) {
	owner, err := wal.LockDirectory(pinned)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, owner.Close())
		}
	}()
	root, dir := owner.Directory()
	var stat syscall.Stat_t
	if err := syscall.Fstat(int(dir.Fd()), &stat); err != nil {
		return nil, err
	}
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(int(dir.Fd()), &fs); err != nil {
		return nil, err
	}
	v := &lockedVolume{
		member: volumeMember{Path: path, Identity: volumeIdentity{Filesystem: fs.Fsid.X__val, Inode: stat.Ino}},
		owner:  owner, root: root, dir: dir,
	}
	if err := v.checkPath(); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *lockedVolume) checkPath() error {
	pinned, err := v.dir.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat(v.member.Path)
	if err != nil {
		return err
	}
	if !os.SameFile(pinned, current) {
		return errors.New("path no longer names the locked data directory")
	}
	return nil
}

func readMembership(root *os.Root) (*volumeMembership, error) {
	m, err := readMembershipRecord(root, volumeMembershipFile)
	if err != nil {
		return nil, err
	}
	completed, err := readMembershipRecord(root, volumeMembershipComplete)
	if err != nil || completed == nil {
		return m, err
	}
	if m != nil || completed.Role != originalVolume || completed.Complete {
		return nil, errors.New("invalid completed volume membership record")
	}
	completed.Complete = true
	return completed, nil
}

func readMembershipRecord(root *os.Root, name string) (_ *volumeMembership, err error) {
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	var data []byte
	if info.IsDir() {
		data, err = readDirectoryMembership(f, info)
	} else if err = validateMembershipInfo(info); err == nil {
		data, err = io.ReadAll(io.LimitReader(f, maxMembershipBytes+1))
	}
	if err != nil {
		return nil, err
	}
	var m volumeMembership
	if len(data) > maxMembershipBytes || strictjson.Unmarshal(data, &m, strictjson.RejectUnknownMembers(true)) != nil ||
		m.Version != 1 || m.Role != originalVolume && m.Role != additionalVolume || m.Role == additionalVolume && !m.Complete ||
		info.IsDir() && (m.Role != originalVolume || m.Complete) ||
		!validVolumeMember(m.Original) || !validVolumeMember(m.Additional) ||
		m.Original.Identity == m.Additional.Identity || m.Original.Path == m.Additional.Path ||
		m.Projects != "" && m.Cutoff != 0 ||
		m.OriginalCatalog != "" && (m.Projects == "" || !backupDigestPattern.MatchString(m.OriginalCatalog)) ||
		m.Projects != "" && !m.Complete && m.OriginalCatalog == "" {
		return nil, errors.New("invalid volume membership record")
	}
	return &m, nil
}

func validVolumeMember(m volumeMember) bool {
	return filepath.IsAbs(m.Path) && filepath.Clean(m.Path) == m.Path && m.Identity.Inode != 0
}

func validateMembershipInfo(info os.FileInfo) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !info.Mode().IsRegular() || !ok || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || info.Mode().Perm()&0022 != 0 {
		return errors.New("unsafe volume membership file")
	}
	return nil
}

func (v *lockedVolume) membership() (*volumeMembership, error) {
	m, err := readMembership(v.root)
	if err != nil {
		return nil, fmt.Errorf("read volume membership in %q: %w", v.member.Path, err)
	}
	return m, nil
}

// Only the staging name can survive an interrupted write before the final
// record is installed. It never authorizes recovery or an append by itself.
func (v *lockedVolume) emptyAdditional(retry bool) (err error) {
	d, err := v.root.Open(".")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	names, err := d.Readdirnames(2)
	if err != nil && err != io.EOF {
		return err
	}
	if len(names) != 0 && !(retry && len(names) == 1 && names[0] == volumeMembershipStage) {
		return errors.New("additional data directory must be empty")
	}
	return nil
}

func removeMembershipStage(root *os.Root) error {
	info, err := root.Lstat(volumeMembershipStage)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		if err := validateMembershipDirectory(info); err != nil {
			return err
		}
		return root.RemoveAll(volumeMembershipStage)
	}
	if err := validateMembershipInfo(info); err != nil {
		return err
	}
	return root.Remove(volumeMembershipStage)
}

// installMembership runs under the owner lock. It either creates a record
// or advances A from pending to complete. Failed stages are left for retry.
func (v *lockedVolume) installMembership(pair volumePair, role string, complete bool) error {
	if err := v.checkPath(); err != nil {
		return err
	}
	if err := removeMembershipStage(v.root); err != nil {
		return err
	}
	completingOriginal := role == originalVolume && complete
	if completingOriginal {
		info, err := v.root.Lstat(volumeMembershipFile)
		if err != nil {
			return err
		}
		if info.IsDir() {
			return v.completeMembershipByRename()
		}
	}
	data, err := json.Marshal(volumeMembership{Version: 1, Role: role, Complete: complete, volumePair: pair})
	if err != nil {
		return err
	}
	if len(data) > maxMembershipBytes {
		return errors.New("volume membership record too large")
	}
	err = writeMembershipFile(v.root, volumeMembershipStage, data)
	if role == originalVolume && errors.Is(err, syscall.ENOSPC) {
		if cleanupErr := removeMembershipStage(v.root); cleanupErr != nil {
			return errors.Join(err, cleanupErr)
		}
		if completingOriginal {
			return v.completeMembershipByRename()
		}
		err = writeDirectoryMembership(v.root, data)
	}
	if err != nil {
		return err
	}
	if err := v.root.Rename(volumeMembershipStage, volumeMembershipFile); err != nil {
		return err
	}
	return v.dir.Sync()
}

func (v *lockedVolume) completeMembershipByRename() error {
	if err := v.root.Rename(volumeMembershipFile, volumeMembershipComplete); err != nil {
		return err
	}
	return v.dir.Sync()
}

func writeMembershipFile(root *os.Root, name string, data []byte) (err error) {
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := f.Chmod(0600); err != nil {
		return err
	}
	if n, err := f.Write(data); err != nil {
		return err
	} else if n != len(data) {
		return io.ErrShortWrite
	}
	return f.Sync()
}

func verifyVolumeMember(want, got volumeMember) error {
	if want != got {
		return fmt.Errorf("registered member %q differs from data directory %q (path or identity changed)", want.Path, got.Path)
	}
	return nil
}

// multiVolumeRefusal is shared by backup and stopped operations until they
// can represent both members of one recovery point.
type multiVolumeRefusal struct {
	operation string
	path      string
}

func (e *multiVolumeRefusal) Error() string {
	return fmt.Sprintf("%s requires a single-directory database (multi-volume database at %q)", e.operation, e.path)
}

func fenceVolumeOperation(root *os.Root, path, additional, operation string) error {
	if additional != "" {
		return &multiVolumeRefusal{operation: operation, path: additional}
	}
	m, err := readMembership(root)
	if err != nil {
		return err
	}
	if m != nil {
		return &multiVolumeRefusal{operation: operation, path: path}
	}
	if _, err := root.Lstat(volumeMembershipStage); err == nil {
		return &multiVolumeRefusal{operation: operation, path: path}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return checkProjectRestore(root)
}

func requireSingleVolume(root *os.Root) error {
	if err := checkProjectRestore(root); err != nil {
		return err
	}
	m, err := readMembership(root)
	if err != nil {
		return err
	}
	if m != nil {
		return fmt.Errorf("multi-volume registered data directories %q and %q must be supplied together as -data-dir and -additional-data-dir, respectively",
			m.Original.Path, m.Additional.Path)
	}
	if _, err := root.Lstat(projectDirectory); err == nil {
		return errors.New("shared data directory requires -project-config")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// A stage without a final record is an interrupted registration. Fence
	// single-volume writes until an explicit retry resolves the membership.
	if _, err := root.Lstat(volumeMembershipStage); err == nil {
		return errors.New("incomplete volume membership; supply both -data-dir and -additional-data-dir to retry")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
