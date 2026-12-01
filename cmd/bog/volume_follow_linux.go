//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func (s *servingStorage) prepareFollowers(c config) (_ *followers, err error) {
	dir := c.dir
	if s.original != nil {
		dir = pinnedFollowerDirectory(s.active.dir)
	}
	commit := s.active.AppendContext
	original := ""
	if s.original != nil {
		original = pinnedFollowerDirectory(s.original.dir)
	}
	f, err := prepareFollowersInherited(c.follow, dir, original, commit)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.close())
		}
	}()
	if c.followJournal {
		if err := f.addJournal(c.journalFile, dir, commit); err != nil {
			return nil, err
		}
	}
	if s.original != nil {
		if err := inheritFollowerProgress(f, pinnedFollowerDirectory(s.original.dir)); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// Follower checkpoints still use their existing atomic path-based writer.
// Anchor the paths to the open owners so a rename cannot retarget writes.
func pinnedFollowerDirectory(dir *os.File) string {
	return fmt.Sprintf("/proc/self/fd/%d", dir.Fd())
}

func inheritFollowerProgress(f *followers, original string) error {
	for _, worker := range f.workers {
		var state string
		switch w := worker.(type) {

		case *journalFollower:
			state = w.statePath
		default:
			continue
		}
		// Once a checkpoint exists on B it is the only progress authority.
		if _, err := os.Lstat(state); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := os.Lstat(filepath.Join(original, filepath.Base(state))); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		switch w := worker.(type) {

		case *journalFollower:
			var previous followers
			if err := previous.addJournal(w.selection, original, w.commit); err != nil {
				return err
			}
			w.position = previous.workers[0].(*journalFollower).position
		}
	}
	return nil
}
