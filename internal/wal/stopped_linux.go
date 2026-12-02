package wal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"bog/internal/store"
)

// StoppedDirectory borrows the pinned owner lock for a read-only inspection.
// Its methods are valid only during the WithStoppedDirectory callback.
type StoppedDirectory struct{ locked lockedDirectory }

// WithStoppedDirectory takes the same exclusive inode lock as writable
// recovery and releases it after inspect returns. It never modifies the
// directory or opens authoritative files for writing.
func WithStoppedDirectory(path string, inspect func(StoppedDirectory) error) error {
	locked, err := openLockedDirectory(path)
	if err != nil {
		return err
	}
	return errors.Join(inspect(StoppedDirectory{locked}), locked.close())
}

// Directory returns the borrowed, locked directory descriptor.
func (d StoppedDirectory) Directory() *os.File { return d.locked.dir }

// Root returns the borrowed pathname-independent root of the stopped owner.
func (d StoppedDirectory) Root() *os.Root { return d.locked.root }

// ReadAuthority selects the retained format or reports os.ErrNotExist for
// ordinary authority. A missing selector after activation fails closed.
func (d StoppedDirectory) ReadAuthority() (Authority, error) {
	return readAuthority(d.locked.root, d.locked.dir)
}

// OpenOrdinary returns the read-only legacy WAL and its commit offset. The
// caller owns the descriptor and must close it before releasing the lock.
func (d StoppedDirectory) OpenOrdinary() (_ *os.File, _ int64, err error) {
	if err := rejectRestoreImage(d.locked.root); err != nil {
		return nil, 0, err
	}
	f, err := openRegular(d.locked.dir, walName, os.O_RDONLY)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, 0, fmt.Errorf("lock WAL: %w", err)
	}
	_, end, _, err := ordinaryBounds(d.locked.dir, f)
	if err != nil {
		return nil, 0, err
	}
	return f, end, nil
}

// WalkSelected validates the retained selector's logical suffix against its
// named tail. The digest and exact frame boundaries bind a stopped copy even
// when the copied file has a new inode. No selector is rewritten.
func (d StoppedDirectory) WalkSelected(ctx context.Context, a Authority, visit func(uint64, store.Row) error) (err error) {
	if err := a.validate(); err != nil {
		return err
	}
	f, err := openRegular(d.locked.dir, a.Tail, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	input := logicalReader{f, a.TailBase}
	if _, err := validateSelectedSuffix(input, info.Size(), a); err != nil {
		return err
	}
	next, err := walkCommittedRows(ctx, input, a.CoveredOffset, a.CommittedEnd, a.NextOrdinal, MaxLiveFrames, visit)
	if err != nil {
		return err
	}
	if next != a.CommittedOrdinal {
		return errors.New("selected WAL suffix ordinal mismatch")
	}
	return nil
}

// WalkCommittedRows reads whole checked frames within a pinned WAL range at
// logical offsets. Rows have stable line bytes and arrive in append order.
// The result is the first unused ordinal. Discard partial results on error.
func WalkCommittedRows(ctx context.Context, input io.ReaderAt, start, end int64, first uint64, visit func(uint64, store.Row) error) (uint64, error) {
	return walkCommittedRows(ctx, input, start, end, first, 0, visit)
}

func walkCommittedRows(ctx context.Context, input io.ReaderAt, start, end int64, first uint64, frameLimit int, visit func(uint64, store.Row) error) (uint64, error) {
	if start < int64(len(magic)) || end < start {
		return 0, errors.New("invalid committed WAL range")
	}
	next := first
	err := walkFramePayloads(ctx, input, start, end, func(i int, pos, _ int64, _ *[frameHeader]byte, payload []byte) error {
		if frameLimit != 0 && i >= frameLimit {
			return ErrCapacity
		}
		err := store.VisitDecoded(payload, func(row store.Row) error {
			if next == ^uint64(0) {
				return errors.New("WAL ordinal overflow")
			}
			ordinal := next
			next++
			if visit != nil {
				return visit(ordinal, row)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("walk committed WAL frame at %d: %w", pos, err)
		}
		return nil
	})
	return next, err
}
