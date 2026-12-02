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
	"runtime"
	"runtime/trace"
	"syscall"
	"unsafe"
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
	}
	var digest hash.Cloner
	if l.suffix != nil {
		var err error
		digest, err = l.suffix.Clone()
		if err != nil {
			return "authority_preparation", err
		}
	}
	synced := make(chan walGroupIO, 1)
	go func() {
		if err := writeGroupFrames(l.f, group); err != nil {
			synced <- walGroupIO{"wal_write", err}
			return
		}
		synced <- walGroupIO{"wal_sync", l.syncGroupWAL()}
	}()
	if digest != nil {
		for _, req := range group {
			// The SHA-256 hash writes cannot fail. Compute the committed
			// suffix digest while the kernel is writing and syncing.
			digest.Write(req.header[:])
			digest.Write(req.payload)
		}
		a.CommittedEnd, a.CommittedOrdinal = next, ordinal
		var sum [32]byte
		a.SuffixSHA256 = hex.EncodeToString(digest.Sum(sum[:0]))
	}
	var staged chan groupRecord
	if l.root != nil {
		// The derived spool is private until publication. Prepare the
		// marker while admitted requests finish their indexes and while
		// the WAL flushes. All three must succeed before selection.
		staged = make(chan groupRecord, 1)
		go func(a Authority) { staged <- l.stageGroupRecord(a, next) }(a)
	}
	abort := func(cause error) error {
		if result := <-synced; result.err != nil {
			cause = errors.Join(cause, result.err)
		}
		if staged != nil {
			record := <-staged
			if record.err != nil {
				cause = errors.Join(cause, record.err)
			}
			if record.name != "" {
				if err := l.removeStage(record.name); err != nil {
					cause = errors.Join(cause, err)
				}
			}
		}
		return l.rollback(cause)
	}
	for i, req := range group {
		if err := req.waitIndexes(); err != nil {
			return "event_index", abort(err)
		}
		f := &prepared[i]
		if tail != nil && tail.search != nil {
			f.search, f.requests = req.frame.search, req.frame.requests
		} else {
			f.search, f.requests = nil, nil
		}
		if events != nil {
			f.eventIPs, f.eventRowBytes = req.frame.eventIPs, req.frame.eventRowBytes
			var err error
			if req.options.events && req.options.projector.MappingIdentity() == events.projector.MappingIdentity() {
				err = events.writePrepared(f, req.postings)
			} else {
				f.eventIPs = eventIPSummary{}
				err = events.index(f, req.payload, req.rows)
			}
			if err != nil {
				return "event_index", abort(err)
			}
		}
	}
	if operation, err := l.commitGroup(staged, synced); err != nil {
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
	if trace.IsEnabled() {
		trace.Logf(context.Background(), "wal.committed", "ordinal=%d end=%d frames=%d", ordinal, next, len(group))
	}
	return "commit", nil
}

type walGroupIO struct {
	operation string
	err       error
}

type groupRecord struct {
	name, target string
	walGroupIO
}

func writeGroupFrames(f file, group []*appendRequest) error {
	defer trace.StartRegion(context.Background(), "wal.write").End()
	if disk, ok := f.(*os.File); ok && len(group) >= 2 {
		// A group is at most 32 vectors. The owner serializes writes and
		// keeps every frame alive until the syscall and commit complete.
		var vectors [2 * maxGroup]syscall.Iovec
		defer runtime.KeepAlive(group)
		for i, req := range group {
			vectors[2*i].Base = &req.header[0]
			vectors[2*i].SetLen(len(req.header))
			vectors[2*i+1].Base = &req.payload[0]
			vectors[2*i+1].SetLen(len(req.payload))
		}
		for remaining := vectors[:2*len(group)]; len(remaining) > 0; {
			n, _, err := syscall.Syscall(syscall.SYS_WRITEV, disk.Fd(), uintptr(unsafe.Pointer(&remaining[0])), uintptr(len(remaining)))
			if err == syscall.EINTR {
				continue
			}
			if err != 0 {
				return &os.PathError{Op: "writev", Path: disk.Name(), Err: err}
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			for len(remaining) > 0 && n >= uintptr(remaining[0].Len) {
				n -= uintptr(remaining[0].Len)
				remaining = remaining[1:]
			}
			if n > 0 {
				remaining[0].Base = (*byte)(unsafe.Add(unsafe.Pointer(remaining[0].Base), n))
				remaining[0].SetLen(int(remaining[0].Len) - int(n))
			}
		}
		return nil
	}
	for _, req := range group {
		if err := writeAll(f, req.header[:]); err != nil {
			return err
		}
		if err := writeAll(f, req.payload); err != nil {
			return err
		}
	}
	return nil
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

func (l *Log) stageGroupRecord(a Authority, offset int64) groupRecord {
	target := markerName
	marker := commitMarker(offset)
	data := marker[:]
	if a.Version != 0 {
		var err error
		data, err = encodeAuthority(a)
		if err != nil {
			return groupRecord{walGroupIO: walGroupIO{"authority_preparation", err}}
		}
		target = AuthorityName
	}
	stage := trace.StartRegion(context.Background(), "wal.authority-stage")
	name, stageErr := l.writeStaged(markerStagePrefix, data)
	stage.End()
	return groupRecord{name, target, walGroupIO{"marker_preparation", stageErr}}
}

// Recovery ignores the staged name. Rename only after both syncs complete,
// then sync the directory before acknowledging any request.
func (l *Log) commitGroup(staged <-chan groupRecord, synced <-chan walGroupIO) (string, error) {
	result := <-synced
	if staged == nil {
		return result.operation, result.err
	}
	record := <-staged
	if result.err != nil {
		if record.name != "" {
			record.err = l.removeStage(record.name)
		}
		if record.err == nil {
			return result.operation, result.err
		}
		return result.operation, errors.Join(result.err, record.err)
	}
	if record.err != nil {
		return record.operation, record.err
	}
	region := trace.StartRegion(context.Background(), "wal.authority-select")
	defer region.End()
	return l.installCommitRecord(record.name, record.target)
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
