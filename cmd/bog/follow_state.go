package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

type followPosition struct {
	Version int    `json:"version"`
	Device  uint64 `json:"device"`
	Inode   uint64 `json:"inode"`
	Offset  int64  `json:"offset"`
	Pending bool   `json:"pending"`
	End     int64  `json:"end,omitempty"`
}

func followStatePath(path, dir string) string {
	hash := sha256.Sum256([]byte(path))
	return filepath.Join(dir, "bog-follow-"+hex.EncodeToString(hash[:])+".json")
}

func readFollowPosition(path string) (*followPosition, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	err = errors.Join(err, f.Close())
	if err != nil {
		return nil, err
	}
	if len(b) > 4096 {
		return nil, errors.New("follow checkpoint too large")
	}
	var p followPosition
	if err = json.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("invalid follow checkpoint: %w", err)
	}
	if p.Version != 1 || p.Offset < 0 || p.End < 0 || (!p.Pending && p.End != 0) {
		return nil, errors.New("invalid follow checkpoint")
	}
	if p.Pending {
		return nil, errors.New("unresolved pending commit; operator recovery required")
	}
	return &p, nil
}

var errFollowNotRegular = errors.New("follow-file is not regular")

// Open nonblocking so a path changed to a FIFO cannot stall startup or handoff.
func openRegularFollow(path string) (*os.File, os.FileInfo, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("%w: %q", errFollowNotRegular, path)
	}
	if err != nil {
		return nil, nil, errors.Join(err, f.Close())
	}
	return f, info, nil
}
func followIdentity(info os.FileInfo) (uint64, uint64, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, errors.New("follow-file identity unavailable")
	}
	return uint64(st.Dev), st.Ino, nil
}
func openFollowFile(path, dir string) (sourceDescriptor, error) {
	return openFollowFileInherited(path, dir, "")
}
func openFollowFileInherited(path, dir, original string) (d sourceDescriptor, err error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return d, err
	}
	absolute = filepath.Clean(absolute)
	d.path, d.statePath = absolute, followStatePath(absolute, dir)
	saved, err := readFollowPosition(d.statePath)
	if err != nil {
		return d, err
	}
	if saved == nil && original != "" {
		saved, err = readFollowPosition(followStatePath(absolute, original))
		if err != nil {
			return d, err
		}
	}
	if saved == nil {
		d.file, d.info, err = openRegularFollow(absolute)
		if err != nil {
			return d, fmt.Errorf("open follow-file %q: %w", path, err)
		}
		dev, ino, e := followIdentity(d.info)
		if e != nil {
			return d, errors.Join(e, d.file.Close())
		}
		d.position = followPosition{Version: 1, Device: dev, Inode: ino}
		return d, nil
	}
	d.position = *saved
	try := func(name string) (bool, error) {
		f, info, e := openRegularFollow(name)
		if e != nil {
			return false, e
		}
		dev, ino, e := followIdentity(info)
		if e != nil {
			return false, errors.Join(e, f.Close())
		}
		if dev != saved.Device || ino != saved.Inode {
			return false, f.Close()
		}
		if info.Size() < saved.Offset {
			return false, errors.Join(fmt.Errorf("follow-file %q truncated below checkpoint", path), f.Close())
		}
		d.file, d.info = f, info
		return true, nil
	}
	found, e := try(absolute)
	if found {
		return d, nil
	}
	if e != nil && !errors.Is(e, os.ErrNotExist) && !errors.Is(e, errFollowNotRegular) {
		return d, e
	}
	directory, e := os.Open(filepath.Dir(absolute))
	if e != nil {
		return d, e
	}
	defer func() { err = errors.Join(err, directory.Close()) }()
	for {
		entries, e := directory.ReadDir(128)
		for _, entry := range entries {
			if entry.Name() == filepath.Base(absolute) || !entry.Type().IsRegular() {
				continue
			}
			found, x := try(filepath.Join(filepath.Dir(absolute), entry.Name()))
			if found {
				return d, nil
			}
			if x != nil && !errors.Is(x, os.ErrNotExist) && !errors.Is(x, errFollowNotRegular) {
				return d, x
			}
		}
		if errors.Is(e, io.EOF) {
			break
		}
		if e != nil {
			return d, e
		}
	}
	// A validated completed cursor whose inode is absent remains paused.
	return d, nil
}
func writeFollowPosition(path string, p followPosition) (err error) {
	return writeFollowCheckpoint(path, p)
}

func writeFollowCheckpoint(path string, p any) (err error) {
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".bog-follow-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer func() {
		if e := os.Remove(name); e != nil && !errors.Is(e, os.ErrNotExist) && !errors.Is(e, errFollowNotRegular) {
			err = errors.Join(err, e)
		}
	}()
	if _, err = f.Write(b); err != nil {
		return errors.Join(err, f.Close())
	}
	if err = f.Sync(); err != nil {
		return errors.Join(err, f.Close())
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(df.Sync(), df.Close())
}
