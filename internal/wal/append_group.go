package wal

import (
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
)

func (l *Log) appendGroup(group []*appendRequest) (_ string, err error) {
	l.mu.Lock()
	poisoned := l.poisoned
	l.mu.Unlock()
	if poisoned != nil {
		return "authority", poisoned
	}
	a := l.authority
	next, ordinal := l.offset+a.TailBase, l.committed.nextOrdinal
	var prepared [maxGroup]Frame
	for i, req := range group {
		f := req.frame
		if next > math.MaxInt64-f.End || f.NextOrdinal > math.MaxUint64-ordinal {
			return "admission", ErrCapacity
		}
		f.Start, f.End = next, next+f.End
		f.FirstOrdinal, f.NextOrdinal = ordinal, ordinal+f.NextOrdinal
		prepared[i] = f
		next, ordinal = f.End, f.NextOrdinal
	}
	if l.s == nil && (next-max(int64(len(magic)), a.CoveredOffset) > MaxTailBytes ||
		len(l.frames)+len(group) > MaxLiveFrames) {
		return "admission", ErrCapacity
	}
	tail := l.captures
	if tail == nil || tail.search == nil {
		for i := range group {
			prepared[i].search = nil
			prepared[i].requests = nil
		}
	}
	var events *eventTailWriter
	if tail != nil && tail.events != nil {
		events = &eventTailWriter{tail: tail.events, next: tail.events.end, projector: l.projector}
		defer func() {
			if err != nil && events.dirty {
				if cleanupErr := tail.events.file.Truncate(tail.events.end); cleanupErr != nil {
					err = errors.Join(err, fmt.Errorf("discard uncommitted event postings: %w", cleanupErr))
				}
			}
		}()
		for i, req := range group {
			f := &prepared[i]
			var err error
			if req.options.events && req.options.projector.MappingIdentity() == events.projector.MappingIdentity() {
				err = events.write(f, req.postings)
			} else {
				err = events.index(f, req.payload, req.rows)
			}
			if err != nil {
				return "event_index", err
			}
		}
	}
	var digest hash.Cloner
	if l.suffix != nil {
		var err error
		digest, err = l.suffix.Clone()
		if err != nil {
			return "authority_preparation", err
		}
	}
	for _, req := range group {
		h := req.header[:]
		if err := writeAll(l.f, h); err != nil {
			return "wal_write", l.rollback(err)
		}
		if err := writeAll(l.f, req.payload); err != nil {
			return "wal_write", l.rollback(err)
		}
		if digest != nil {
			if err := errors.Join(writeAll(digest, h), writeAll(digest, req.payload)); err != nil {
				return "authority_preparation", l.rollback(err)
			}
		}
	}
	if err := l.f.Sync(); err != nil {
		return "wal_sync", l.rollback(err)
	}
	if l.root != nil {
		var operation string
		var err error
		if digest != nil {
			a.CommittedEnd, a.CommittedOrdinal = next, ordinal
			a.SuffixSHA256 = hex.EncodeToString(digest.Sum(nil))
			operation, err = l.selectAuthority(a)
		} else {
			operation, err = l.commit(next)
		}
		if err != nil {
			if !errors.Is(err, ErrUncertain) {
				err = l.rollback(err)
			}
			return operation, err
		}
	}
	if l.s != nil {
		for _, req := range group {
			l.s.Publish(req.rows)
		}
	}
	l.mu.Lock()
	l.offset, l.suffix, l.authority = next-a.TailBase, digest, a
	l.committed = captureBoundary{next, ordinal}
	if l.s == nil {
		for i, frame := range prepared[:len(group)] {
			if frame.search != nil {
				tail.search.attach(frame.search)
				group[i].frame.search = nil
			}
			if frame.requests != nil {
				tail.search.attachRequest(frame.requests)
				group[i].frame.requests = nil
			}
			l.addFrame(frame)
		}
	}
	if events != nil {
		events.tail.end = events.next
	}
	l.publishLive(group)
	l.mu.Unlock()
	return "commit", nil
}

func (l *Log) rollback(cause error) error {
	if err := l.f.Truncate(l.offset); err != nil {
		return errors.Join(ErrUncertain, cause, fmt.Errorf("truncate WAL: %w", err))
	}
	if err := l.f.Sync(); err != nil {
		return errors.Join(ErrUncertain, cause, fmt.Errorf("sync truncated WAL: %w", err))
	}
	if _, err := l.f.Seek(l.offset, io.SeekStart); err != nil {
		return errors.Join(ErrUncertain, cause, fmt.Errorf("seek truncated WAL: %w", err))
	}
	return cause
}
