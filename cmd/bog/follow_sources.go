package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"bog/internal/store"
)

type followFlags []string

func (f *followFlags) String() string { return fmt.Sprint([]string(*f)) }
func (f *followFlags) Set(s string) error {
	if s == "" {
		return errors.New("empty follow-file path")
	}
	*f = append(*f, s)
	return nil
}

type followFlagTarget struct{ target **followFlags }

func (f followFlagTarget) String() string {
	if *f.target == nil {
		return "[]"
	}
	return (*f.target).String()
}
func (f followFlagTarget) Set(s string) error {
	if *f.target == nil {
		*f.target = new(followFlags)
	}
	return (*f.target).Set(s)
}
func registerFollowFlags(fs *flag.FlagSet, target **followFlags) {
	fs.Var(followFlagTarget{target}, "follow-file", "follow an application log file (repeatable)")
}

type sourceDescriptor struct {
	path      string
	file      *os.File
	info      os.FileInfo
	statePath string
	position  followPosition
}
type sourceCommit func(context.Context, []byte, []store.Row) error

const followPoll = 200 * time.Millisecond

func waitForFollowPoll(ctx context.Context) bool {
	timer := time.NewTimer(followPoll)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

type sourceWorker interface {
	run(context.Context) error
	close() error
}
type followers struct {
	workers    []sourceWorker
	cancel     context.CancelFunc
	done       chan struct{}
	failed     chan struct{}
	mu         sync.Mutex
	err        error
	identities map[[2]uint64]*fileFollower
}

func prepareFollowers(paths *followFlags, dir string, commit sourceCommit) (*followers, error) {
	return prepareFollowersInherited(paths, dir, "", commit)
}
func prepareFollowersInherited(paths *followFlags, dir, original string, commit sourceCommit) (*followers, error) {
	f := &followers{done: make(chan struct{}), failed: make(chan struct{})}
	if paths == nil {
		return f, nil
	}
	for _, p := range *paths {
		d, err := openFollowFileInherited(p, dir, original)
		if err != nil {
			return nil, errors.Join(err, f.close())
		}
		file := &fileFollower{source: d, commit: commit}
		for _, w := range f.workers {
			if other, ok := w.(*fileFollower); ok && sameFollowPosition(d.position, other.source.position) {
				return nil, errors.Join(fmt.Errorf("duplicate follow-file %q", p), file.close(), f.close())
			}
		}
		f.workers = append(f.workers, file)
	}
	return f, nil
}
func sameFollowPosition(a, b followPosition) bool { return a.Device == b.Device && a.Inode == b.Inode }
func (f *followers) setupIdentities() error {
	f.identities = make(map[[2]uint64]*fileFollower)
	for _, w := range f.workers {
		if file, ok := w.(*fileFollower); ok {
			key := [2]uint64{file.source.position.Device, file.source.position.Inode}
			if f.identities[key] != nil {
				return fmt.Errorf("duplicate follow-file %q", file.source.path)
			}
			f.identities[key] = file
			file.owner = f
		}
	}
	return nil
}
func (f *followers) visitPausedFiles(visit func(project, path string, committedOffsetBytes int64)) {
	type pause struct {
		project, path string
		offset        int64
	}
	var records []pause
	f.mu.Lock()
	for _, w := range f.workers {
		if file, ok := w.(*fileFollower); ok && file.source.file == nil {
			records = append(records, pause{file.project, file.source.path, file.source.position.Offset})
		}
	}
	f.mu.Unlock()
	for _, record := range records {
		visit(record.project, record.path, record.offset)
	}
}
func (f *followers) start() {
	if err := f.setupIdentities(); err != nil {
		f.err = err
		close(f.failed)
		close(f.done)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	var wg sync.WaitGroup
	for _, w := range f.workers {
		wg.Add(1)
		go func(w sourceWorker) {
			defer wg.Done()
			if err := w.run(ctx); err != nil {
				f.mu.Lock()
				if f.err == nil {
					f.err = err
					close(f.failed)
				} else {
					f.err = errors.Join(f.err, err)
				}
				f.mu.Unlock()
			}
		}(w)
	}
	go func() { wg.Wait(); close(f.done) }()
}
func (f *followers) stop() {
	if f.cancel != nil {
		f.cancel()
	}
}
func (f *followers) wait(ctx context.Context) error {
	select {
	case <-f.done:
	case <-ctx.Done():
		select {
		case <-f.done:
		default:
			return ctx.Err()
		}
	}
	return nil
}
func (f *followers) workerError() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}
func (f *followers) close() error {
	var err error
	for _, w := range f.workers {
		err = errors.Join(err, w.close())
	}
	return err
}
