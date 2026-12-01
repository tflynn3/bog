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
	workers []sourceWorker
	cancel  context.CancelFunc
	done    chan struct{}
	failed  chan struct{}
	mu      sync.Mutex
	err     error
}

func prepareFollowers(paths *followFlags, dir string, commit sourceCommit) (*followers, error) {
	f := &followers{done: make(chan struct{}), failed: make(chan struct{})}
	if paths == nil {
		return f, nil
	}
	for _, p := range *paths {
		d, err := openFollowFile(p, dir)
		if err != nil {
			return nil, errors.Join(err, f.close())
		}
		for _, w := range f.workers {
			if file, ok := w.(*fileFollower); ok && os.SameFile(d.info, file.source.info) {
				return nil, errors.Join(fmt.Errorf("duplicate follow-file %q", p), d.file.Close(), f.close())
			}
		}
		f.workers = append(f.workers, &fileFollower{source: d, commit: commit})
	}
	return f, nil
}
func (f *followers) start() {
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
