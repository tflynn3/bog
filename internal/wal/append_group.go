package wal

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"runtime/trace"
	"syscall"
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
	// A short active checkpoint can keep its covered prefix in the same
	// inode. Count the physical prefix against the existing byte ceiling.
	if l.s == nil && (next-max(int64(len(magic)), a.TailBase) > MaxTailBytes ||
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
				err = events.writePrepared(f, req.postings)
			} else {
				f.eventIPs = eventIPSummary{}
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
	if digest != nil {
		a.CommittedEnd, a.CommittedOrdinal = next, ordinal
		var sum [32]byte
		a.SuffixSHA256 = hex.EncodeToString(digest.Sum(sum[:0]))
	}
	if operation, err := l.commitGroup(a, next); err != nil {
		if !errors.Is(err, ErrUncertain) {
			err = l.rollback(err)
		}
		return operation, err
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

func (l *Log) syncGroupWAL() error {
	region := trace.StartRegion(context.Background(), "wal.sync")
	defer region.End()
	if f, ok := l.f.(*os.File); ok {
		// Appends need durable data and file size. Directory entries are
		// synced when installed, and later metadata changes are immaterial.
		for {
			err := syscall.Fdatasync(int(f.Fd()))
			if err != syscall.EINTR {
				return err
			}
		}
	}
	return l.f.Sync()
}

// The staged marker and WAL can be synced independently. The staged name is
// ignored by recovery. Only rename it after both syncs have completed, then
// sync the directory before acknowledging the group.
func (l *Log) commitGroup(a Authority, offset int64) (string, error) {
	if l.root == nil {
		return "wal_sync", l.syncGroupWAL()
	}
	target := markerName
	marker := commitMarker(offset)
	data := marker[:]
	if a.Version != 0 {
		var err error
		data, err = encodeAuthority(a)
		if err != nil {
			return "authority_preparation", err
		}
		target = AuthorityName
	}
	synced := make(chan error, 1)
	go func() { synced <- l.syncGroupWAL() }()
	stage := trace.StartRegion(context.Background(), "wal.authority-stage")
	name, stageErr := l.writeStaged(markerStagePrefix, data)
	stage.End()
	if syncErr := <-synced; syncErr != nil {
		if name != "" {
			stageErr = errors.Join(stageErr, l.removeStage(name))
		}
		return "wal_sync", errors.Join(syncErr, stageErr)
	}
	if stageErr != nil {
		return "marker_preparation", stageErr
	}
	region := trace.StartRegion(context.Background(), "wal.authority-select")
	defer region.End()
	return l.installCommitRecord(name, target)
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

func (w *eventTailWriter) writePrepared(f *Frame, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	w.dirty = true
	n, err := w.tail.file.WriteAt(data, w.next)
	if err != nil {
		cause := fmt.Errorf("write WAL event postings: %w", err)
		if errors.Is(err, syscall.ENOSPC) {
			return eventSpoolNoSpace{cause}
		}
		return cause
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	f.eventBase, f.eventCount = w.next, n/walEventPostingSize
	w.next += int64(n)
	return nil
}
