package patterns

import (
	"context"
	"errors"
	"log"
	"sync/atomic"
	"time"

	"bog/internal/store"
)

const (
	learnSliceRows = 2048
	pollInterval   = 200 * time.Millisecond
)

var (
	firstTime = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	afterTime = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
)

type Learner struct {
	slots    chan struct{}
	open     OpenRows
	model    atomic.Pointer[Model]
	observed atomic.Uint64
	cancel   context.CancelFunc
	done     chan struct{}
}

// Start starts one worker with at most one storage capture at a time. Shared
// installations can limit aggregate learner captures by supplying one pool.
func Start(ctx context.Context, open OpenRows, slots chan struct{}) *Learner {
	ctx, cancel := context.WithCancel(ctx)
	l := &Learner{open: open, slots: slots, cancel: cancel, done: make(chan struct{})}
	l.model.Store(newModel())
	go l.run(ctx)
	return l
}

func (l *Learner) Model() *Model { return l.model.Load() }

// Lag is in committed rows as of the most recent learner poll.
func (l *Learner) Lag() uint64 {
	through := l.Model().Through()
	return max(l.observed.Load(), through) - through
}

func (l *Learner) Stop() { l.cancel() }

func (l *Learner) Wait(ctx context.Context) error {
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Learner) run(ctx context.Context) {
	defer close(l.done)
	timer := time.NewTimer(0)
	defer timer.Stop()
	var reported string
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		more, err := l.learn(ctx)
		if err != nil && ctx.Err() == nil && err.Error() != reported {
			reported = err.Error()
			log.Printf("learn patterns: %v", err)
		} else if err == nil {
			reported = ""
		}
		if more {
			// Yield the capture between slices while catching up, even if the
			// WAL stays busy. Idle installations poll at a lower rate.
			timer.Reset(time.Millisecond)
		} else {
			timer.Reset(pollInterval)
		}
	}
}

func (l *Learner) learn(ctx context.Context) (bool, error) {
	if l.slots != nil {
		select {
		case l.slots <- struct{}{}:
			defer func() { <-l.slots }()
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	work := store.NewQueryWork(ctx, ^uint64(0))
	if err := work.Charge(); err != nil {
		return false, err
	}
	rows, err := l.open(ctx, work)
	if err != nil {
		return false, err
	}
	base := l.Model()
	head := rows.NextOrdinal()
	l.observed.Store(head)
	from := base.Through()
	if head < from {
		return false, errors.Join(errors.New("pattern source moved backwards"), rows.Close())
	}
	if head == from {
		return false, rows.Close()
	}
	through := from + min(head-from, learnSliceRows)
	builder := base.edit(through)
	err = rows.Visit(ctx, firstTime, afterTime, from, through, work, func(_ uint64, row store.Row) error {
		builder.observe(row.Line)
		return nil
	})
	if err = errors.Join(err, rows.Close(), ctx.Err()); err != nil {
		return false, err
	}
	l.model.Store(builder.model)
	return through < head, nil
}
