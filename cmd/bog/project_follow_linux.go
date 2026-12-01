//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
)

// prepareProjectFollowers attaches every source to its project's WAL and
// checkpoint directory before any worker is started.
func prepareProjectFollowers(cfg projectConfig, storage *projectStorage) (_ *followers, err error) {
	all := &followers{done: make(chan struct{}), failed: make(chan struct{})}
	defer func() {
		if err != nil {
			err = errors.Join(err, all.close())
		}
	}()
	for i, id := range cfg.ids {
		owner := storage.owners[i]
		options := cfg.options[id]
		paths := followFlags(options.FollowFiles)
		group, e := prepareFollowers(&paths, pinnedFollowerDirectory(owner.dir), owner.AppendContext)
		if e != nil {
			return nil, fmt.Errorf("project %q: %w", id, e)
		}
		for _, w := range group.workers {
			file := w.(*fileFollower)
			for _, prior := range all.workers {
				if other, ok := prior.(*fileFollower); ok && os.SameFile(file.source.info, other.source.info) {
					return nil, errors.Join(fmt.Errorf("duplicate follow-file in project %q", id), group.close())
				}
			}
		}
		all.workers = append(all.workers, group.workers...)
		for _, path := range options.FollowJournals {
			if path == "" {
				return nil, fmt.Errorf("project %q: empty journal path", id)
			}
			if e := all.addJournal(path, pinnedFollowerDirectory(owner.dir), owner.AppendContext); e != nil {
				return nil, fmt.Errorf("project %q: %w", id, e)
			}
			all.workers[len(all.workers)-1].(*journalFollower).project = id
		}
		if bool(options.FollowJournal) {
			if e := all.addJournal("", pinnedFollowerDirectory(owner.dir), owner.AppendContext); e != nil {
				return nil, fmt.Errorf("project %q: %w", id, e)
			}
			all.workers[len(all.workers)-1].(*journalFollower).project = id
		}
	}
	return all, nil
}
