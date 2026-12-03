package checkpoint

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"syscall"
)

// Publisher owns the live staging reservations for a pinned directory. Use
// one per directory, including during recovery. The WAL owner holds its
// directory lock and keeps root and dir open through publication and recovery.
type Publisher struct {
	mu             sync.Mutex
	root           *os.Root
	dir            *os.File
	stage          stagingAccount
	dictionary     bool
	packed         bool
	archives       bool
	archivePacking bool
}

func NewPublisher(root *os.Root, dir *os.File, budget *Budget) *Publisher {
	return &Publisher{root: root, dir: dir, stage: stagingAccount{budget: budget}}
}

// NewDictionaryPublisher enables compressed blocks for newly published rows.
func NewDictionaryPublisher(root *os.Root, dir *os.File, budget *Budget) *Publisher {
	p := NewPublisher(root, dir, budget)
	p.dictionary = true
	return p
}

// NewPackedPublisher enables typed v5 blocks with a raw fallback for new output.
func NewPackedPublisher(root *os.Root, dir *os.File, budget *Budget) *Publisher {
	p := NewPublisher(root, dir, budget)
	p.packed = true
	return p
}

// NewArchivePublisher keeps new live blocks immutable across advances and
// publishes their paged selector. Ordinary WAL bootstrap still uses v1.
func NewArchivePublisher(root *os.Root, dir *os.File, budget *Budget) *Publisher {
	p := NewPackedPublisher(root, dir, budget)
	p.archives = true
	return p
}

// NewSharedTemplateArchivePublisher enables v6 blocks for newly sealed
// archives. Previously published blocks remain immutable.
func NewSharedTemplateArchivePublisher(root *os.Root, dir *os.File, budget *Budget) *Publisher {
	p := NewArchivePublisher(root, dir, budget)
	p.archivePacking = true
	return p
}

// PublishCaptured publishes a committed prefix using this publisher's budget.
// A non-nil manifest identifies the durable authority even if cleanup failed.
func (p *Publisher) PublishCaptured(ctx context.Context, input io.ReaderAt, end int64, previous *Manifest, next uint64, source string) (*Manifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !p.mu.TryLock() {
		return nil, syscall.EWOULDBLOCK
	}
	defer p.mu.Unlock()
	if p.stage.budget == nil {
		return nil, errors.New("missing checkpoint publication budget")
	}
	if p.stage.pending {
		return nil, ErrPublicationUncertain
	}
	return publishCaptured(ctx, p.root, p.dir, input, end, previous, next, source, &p.stage, p.dictionary, p.packed)
}

// RecoverCaptured validates and syncs the authority, reclaims losing outputs,
// and settles staging charges. The validator runs under the publication lock.
func (p *Publisher) RecoverCaptured(authoritative func() (*Manifest, error)) error {
	if !p.mu.TryLock() {
		return syscall.EWOULDBLOCK
	}
	defer p.mu.Unlock()
	return recoverCapturedWithBudget(p.root, p.dir, authoritative, &p.stage)
}

type stagingAccount struct {
	budget  *Budget
	charges []*Reservation
	pending bool
}

func (s *stagingAccount) reserve(ctx context.Context, size int) error {
	if s == nil {
		return ctx.Err()
	}
	charge, err := s.budget.Reserve(ctx, StagingBytes, uint64(size))
	if err != nil {
		return err
	}
	s.charges = append(s.charges, charge)
	return nil
}

func (s *stagingAccount) settle() {
	if s == nil {
		return
	}
	for _, charge := range s.charges {
		charge.Release()
	}
	s.charges = nil
	s.pending = false
}
