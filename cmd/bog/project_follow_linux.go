//go:build linux

package main

import (
	"errors"
	"fmt"
)

// prepareProjectFollowers attaches every source to its project's WAL and
// checkpoint directory before any worker is started.
func prepareProjectFollowers(cfg projectConfig, storage *projectStorage, writes map[string]*projectWriteGate) (_ *followers, err error) {
	all := &followers{done: make(chan struct{}), failed: make(chan struct{})}
	defer func() {
		if err != nil {
			err = errors.Join(err, all.close())
		}
	}()
	for i, id := range cfg.ids {
		project := storage.projects[i]
		options := cfg.options[id]
		gate := writes[id]
		dir := pinnedFollowerDirectory(project.active.dir)
		paths := followFlags(options.FollowFiles)
		original := ""
		if project.original != nil {
			original = pinnedFollowerDirectory(project.original.dir)
		}
		group, e := prepareFollowersInherited(&paths, dir, original, project.AppendContext)
		if e != nil {
			return nil, fmt.Errorf("project %q: %w", id, e)
		}
		for _, w := range group.workers {
			file := w.(*fileFollower)
			file.writeGate = gate
			file.project = id
			for _, prior := range all.workers {
				if other, ok := prior.(*fileFollower); ok && sameFollowPosition(file.source.position, other.source.position) {
					return nil, errors.Join(fmt.Errorf("duplicate follow-file in project %q", id), group.close())
				}
			}
		}
		start := len(all.workers)
		all.workers = append(all.workers, group.workers...)
		addJournal := func(path string) error {
			if err := all.addJournal(path, dir, project.AppendContext); err != nil {
				return fmt.Errorf("project %q: %w", id, err)
			}
			journal := all.workers[len(all.workers)-1].(*journalFollower)
			journal.project = id
			journal.writeGate = gate
			return nil
		}
		for _, path := range options.FollowJournals {
			if path == "" {
				return nil, fmt.Errorf("project %q: empty journal path", id)
			}
			if err := addJournal(path); err != nil {
				return nil, err
			}
		}
		if options.FollowJournal {
			if err := addJournal(""); err != nil {
				return nil, err
			}
		}
		if project.original != nil {
			group := &followers{workers: all.workers[start:]}
			if err := inheritFollowerProgress(group, pinnedFollowerDirectory(project.original.dir)); err != nil {
				return nil, fmt.Errorf("project %q: %w", id, err)
			}
		}
	}
	return all, nil
}
