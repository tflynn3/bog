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

func openFollowFile(path, dir string) (sourceDescriptor, error) {
	var d sourceDescriptor
	absolute, err := filepath.Abs(path)
	if err != nil {
		return d, err
	}
	absolute = filepath.Clean(absolute)
	file, err := os.Open(absolute)
	if err != nil {
		return d, fmt.Errorf("open follow-file %q: %w", path, err)
	}
	fail := func(e error) (sourceDescriptor, error) { return d, errors.Join(e, file.Close()) }
	info, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	if !info.Mode().IsRegular() {
		return fail(fmt.Errorf("follow-file %q is not regular", path))
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fail(errors.New("follow-file identity unavailable"))
	}
	hash := sha256.Sum256([]byte(absolute))
	statePath := filepath.Join(dir, "bog-follow-"+hex.EncodeToString(hash[:])+".json")
	pos := followPosition{Version: 1, Device: uint64(stat.Dev), Inode: stat.Ino}
	sf, err := os.Open(statePath)
	if err == nil {
		b, e := io.ReadAll(io.LimitReader(sf, 4097))
		e = errors.Join(e, sf.Close())
		if e != nil {
			return fail(e)
		}
		if len(b) > 4096 {
			return fail(errors.New("follow checkpoint too large"))
		}
		var saved followPosition
		if e = json.Unmarshal(b, &saved); e != nil {
			return fail(fmt.Errorf("invalid follow checkpoint: %w", e))
		}
		if saved.Version != 1 || saved.Offset < 0 || saved.Device != pos.Device || saved.Inode != pos.Inode || saved.Offset > info.Size() {
			return fail(fmt.Errorf("follow-file %q identity or checkpoint mismatch", path))
		}
		if saved.Pending {
			return fail(fmt.Errorf("follow-file %q has an unresolved pending commit; operator recovery required", path))
		}
		pos = saved
	} else if !errors.Is(err, os.ErrNotExist) {
		return fail(err)
	}
	return sourceDescriptor{path: absolute, file: file, info: info, statePath: statePath, position: pos}, nil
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
		if e := os.Remove(name); e != nil && !errors.Is(e, os.ErrNotExist) {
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
