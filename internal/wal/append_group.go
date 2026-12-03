package wal

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"math/bits"
	"os"
	"runtime"
	"runtime/trace"
	"sync"
	"syscall"
	"unsafe"
)

// A coalescing group can hash an immutable queue prefix before it acquires
// the fence. Its plan is usable only while the same digest is authoritative.
type groupDigest struct {
	base, sum hash.Cloner
	count     int
}

func (l *Log) appendGroup(group []*appendRequest, digest groupDigest) (_ string, err error) {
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
	if l.suffix == nil {
		digest = groupDigest{}
	} else {
		if digest.base != l.suffix {
			sum, err := l.suffix.Clone()
			if err != nil {
				return "authority_preparation", err
			}
			digest = groupDigest{base: l.suffix, sum: sum}
		}
		a.CommittedEnd, a.CommittedOrdinal = next, ordinal
	}
	if operation, err := l.writeAndCommitGroup(&a, digest, tail, events, prepared[:len(group)], group, next); err != nil {
		return operation, err
	}
	if l.s != nil {
		for _, req := range group {
			l.s.Publish(req.rows)
		}
	}
	l.mu.Lock()
	l.offset, l.suffix, l.authority = next-a.TailBase, digest.sum, a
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

// writeAndCommitGroup owns the staged marker and joins all I/O and index
// preparation on every path. The caller publishes only on success.
func (l *Log) writeAndCommitGroup(a *Authority, digest groupDigest, tail *captureFile, events *eventTailWriter,
	frames []Frame, group []*appendRequest, next int64,
) (string, error) {
	var operation string
	var err error
	if l.root != nil && len(group) == 1 && l.serialForRawReads.Load() && group[0].options.recentRawQuery() {
		operation, err = l.commitSerialGroup(a, digest, tail, events, frames, group, next)
	} else {
		operation, err = l.commitConcurrentGroup(a, digest, tail, events, frames, group, next)
	}
	if err != nil && !errors.Is(err, ErrUncertain) {
		err = l.rollback(err)
	}
	return operation, err
}

func (l *Log) commitConcurrentGroup(a *Authority, digest groupDigest, tail *captureFile, events *eventTailWriter,
	frames []Frame, group []*appendRequest, next int64,
) (string, error) {
	synced := make(chan walGroupIO, 1)
	var walWritten, recordWritten chan struct{}
	if l.root != nil {
		walWritten, recordWritten = make(chan struct{}), make(chan struct{})
	}
	// A retained group hashes the entire write before its selector can
	// reach disk. Start syncing the WAL independently for these groups.
	// Ordinary markers are cheap to stage, so keep their writes together
	// for the filesystem journal.
	overlapDigest := digest.sum != nil && digest.count < len(group) && len(group) > 1 &&
		next-frames[digest.count].Start >= 1<<20
	go func() {
		err := writeGroupFrames(l.f, group)
		if walWritten != nil {
			close(walWritten)
		}
		if err != nil {
			synced <- walGroupIO{"wal_write", err}
			return
		}
		if next-frames[0].Start >= 1<<20 {
			if err := l.startGroupWriteback(next - a.TailBase); err != nil {
				synced <- walGroupIO{"wal_write", err}
				return
			}
		}
		if recordWritten != nil && !overlapDigest {
			<-recordWritten
		}
		synced <- walGroupIO{"wal_sync", l.syncGroupWAL()}
	}()
	var staged chan groupRecord
	if l.root != nil {
		// The derived spool is private until publication. Prepare the
		// marker while admitted requests finish their indexes and while
		// the WAL flushes. All three must succeed before selection.
		staged = make(chan groupRecord, 1)
		go func() {
			hashGroup(a, digest, group)
			staged <- l.stageGroupRecord(*a, next, recordWritten, walWritten)
		}()
	}
	// Let both writes reach the filesystem before running CPU-heavy
	// index preparation on the only Go processor. The syncs can then
	// progress while that processor builds the private posting spool.
	if walWritten != nil && runtime.GOMAXPROCS(0) == 1 {
		<-walWritten
		<-recordWritten
	}
	indexErr := prepareGroupIndexes(tail, events, frames, group)
	return l.commitGroup(staged, synced, indexErr)
}

// A single append during interactive reads uses one disk worker. Running the
// WAL and selector syncs simultaneously can delay scheduling HTTP connections
// while the runtime reclaims processors from the blocking filesystem calls.
func (l *Log) commitSerialGroup(a *Authority, digest groupDigest, tail *captureFile, events *eventTailWriter,
	frames []Frame, group []*appendRequest, next int64,
) (string, error) {
	if err := writeGroupFrames(l.f, group); err != nil {
		return "wal_write", err
	}
	if err := prepareGroupIndexes(tail, events, frames, group); err != nil {
		return "event_index", err
	}
	hashGroup(a, digest, group)
	record, staged := l.prepareGroupRecord(*a, next)
	if record.err != nil {
		return record.operation, record.err
	}
	if err := l.syncGroupWAL(); err != nil {
		return "wal_sync", errors.Join(err, staged.Close(), l.removeStage(record.name))
	}
	record = l.syncGroupRecord(record, staged)
	if record.err != nil {
		return record.operation, record.err
	}
	return l.selectGroupRecord(record.name, record.target)
}

// Kick large dirty extents after signaling that the data was written. The
// staged selector can flush in parallel without waiting for writeback.
// The later fdatasync supplies the WAL durability barrier.
func (l *Log) startGroupWriteback(end int64) error {
	if disk, ok := l.f.(*os.File); ok {
		defer trace.StartRegion(context.Background(), "wal.writeback").End()
		return startWALWriteback(disk, l.offset, end)
	}
	return nil
}

func hashGroup(a *Authority, digest groupDigest, group []*appendRequest) {
	if digest.sum == nil {
		return
	}
	defer trace.StartRegion(context.Background(), "wal.authority-digest").End()
	digest.write(group[digest.count:])
	var sum [32]byte
	a.SuffixSHA256 = hex.EncodeToString(digest.sum.Sum(sum[:0]))
}

func (d *groupDigest) write(group []*appendRequest) {
	for _, req := range group {
		// SHA-256 Write cannot fail.
		d.sum.Write(req.header[:])
		d.sum.Write(req.payload)
	}
	d.count += len(group)
}

type walGroupIO struct {
	operation string
	err       error
}

type groupRecord struct {
	name, target string
	walGroupIO
}

func prepareGroupIndexes(tail *captureFile, events *eventTailWriter, frames []Frame, group []*appendRequest) error {
	opts := prepareOptions{search: tail != nil && tail.search != nil, events: events != nil}
	if events != nil {
		opts.projector = events.projector
	}
	if err := buildGroupIndexes(group, opts); err != nil {
		return err
	}
	var pending [maxGroup][]byte
	count := 0
	var offset int64
	for i, req := range group {
		f := &frames[i]
		if tail != nil && tail.search != nil {
			f.search, f.requests = req.frame.search, req.frame.requests
		} else {
			f.search, f.requests = nil, nil
		}
		if events == nil {
			continue
		}
		if req.options.events && req.options.projector.MappingIdentity() == events.projector.MappingIdentity() {
			f.eventIPs, f.eventRowBytes = req.frame.eventIPs, req.frame.eventRowBytes
			if len(req.postings) != 0 {
				if count == 0 {
					offset = events.next
				}
				f.shortEventTimes = req.frame.shortEventTimes
				f.eventBase, f.eventCount = events.next, len(req.postings)/int(f.eventPostingSize())
				events.next += int64(len(req.postings))
				pending[count] = req.postings
				count++
			}
			continue
		}
		if err := events.writePreparedGroup(pending[:count], offset); err != nil {
			return err
		}
		count = 0
		f.eventIPs = eventIPSummary{}
		if err := events.index(f, req.payload, &req.preparedBatch); err != nil {
			return err
		}
	}
	if count != 0 {
		return events.writePreparedGroup(pending[:count], offset)
	}
	return nil
}

// Build the remaining indexes after group admission and join all workers
// before their prepared batches are released.
func buildGroupIndexes(group []*appendRequest, opts prepareOptions) error {
	processors := runtime.GOMAXPROCS(0)
	if processors > 1 && group[0].frame.End < bulkFrameBytes && group[0].options.recentRawQuery() {
		// A paced burst can finish while narrow readers are still being
		// dispatched. Leave a processor for them during posting work.
		processors--
	}
	width := min(processors, len(group))
	var workers sync.WaitGroup
	var failures [maxGroup]error
	build := func(first int) {
		for i := first; i < len(group); i += width {
			req := group[i]
			if !req.needsIndexes {
				continue
			}
			// A queued request may have validated its rows before a
			// mapping or tail replacement. Use the fenced projector.
			req.options.search, req.options.events, req.options.projector = opts.search, opts.events, opts.projector
			if err := req.prepareIndexes(); err != nil {
				failures[i] = err
				return
			}
		}
	}
	for i := 1; i < width; i++ {
		workers.Go(func() { build(i) })
	}
	build(0)
	workers.Wait()
	return errors.Join(failures[:len(group)]...)
}

func writeGroupFrames(f file, group []*appendRequest) error {
	defer trace.StartRegion(context.Background(), "wal.write").End()
	if disk, ok := f.(*os.File); ok {
		// A group is at most 64 vectors. The owner serializes writes and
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
			remaining = consumeVectors(remaining, n)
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

func consumeVectors(remaining []syscall.Iovec, n uintptr) []syscall.Iovec {
	for len(remaining) > 0 && n >= uintptr(remaining[0].Len) {
		n -= uintptr(remaining[0].Len)
		remaining = remaining[1:]
	}
	if n > 0 {
		remaining[0].Base = (*byte)(unsafe.Add(unsafe.Pointer(remaining[0].Base), n))
		remaining[0].SetLen(int(remaining[0].Len) - int(n))
	}
	return remaining
}

// Initiate data writeback while the authority is staged. Only the subsequent
// fdatasync is a durability barrier. Filesystems without range writeback
// continue directly to fdatasync.
func startWALWriteback(f *os.File, start, end int64) error {
	const syncFileRangeWrite = 2
	for {
		switch err := syscall.SyncFileRange(int(f.Fd()), start, end-start, syncFileRangeWrite); err {
		case nil, syscall.ENOSYS, syscall.EOPNOTSUPP, syscall.EINVAL:
			return nil
		case syscall.EINTR:
			continue
		default:
			return &os.PathError{Op: "start WAL writeback", Path: f.Name(), Err: err}
		}
	}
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

func (l *Log) stageGroupRecord(a Authority, offset int64, written chan<- struct{}, walWritten <-chan struct{}) groupRecord {
	record, f := l.prepareGroupRecord(a, offset)
	close(written)
	if record.err != nil {
		return record
	}
	// Finish both writes before either sync begins so the filesystem
	// can make them durable in one journal transaction. The staged
	// record remains private until both syncs succeed.
	<-walWritten
	return l.syncGroupRecord(record, f)
}

func (l *Log) prepareGroupRecord(a Authority, offset int64) (groupRecord, *os.File) {
	target := markerName
	marker := commitMarker(offset)
	data := marker[:]
	if a.Version != 0 {
		var err error
		data, err = encodeAuthority(a)
		if err != nil {
			return groupRecord{walGroupIO: walGroupIO{"authority_preparation", err}}, nil
		}
		target = AuthorityName
	}
	defer trace.StartRegion(context.Background(), "wal.authority-stage").End()
	name, f, err := l.prepareStaged(markerStagePrefix, data)
	return groupRecord{name, target, walGroupIO{"marker_preparation", err}}, f
}

func (l *Log) syncGroupRecord(record groupRecord, f *os.File) groupRecord {
	defer trace.StartRegion(context.Background(), "wal.authority-sync").End()
	record.name, record.err = l.syncStaged(record.name, f)
	return record
}

// Recovery ignores the staged name. Rename only after both syncs complete,
// then sync the directory before acknowledging any request.
func (l *Log) commitGroup(staged <-chan groupRecord, synced <-chan walGroupIO, indexErr error) (string, error) {
	result := <-synced
	if indexErr != nil {
		if result.err != nil {
			indexErr = errors.Join(indexErr, result.err)
		}
		result = walGroupIO{"event_index", indexErr}
	}
	if staged == nil {
		return result.operation, result.err
	}
	record := <-staged
	if result.err != nil {
		if record.name != "" {
			record.err = errors.Join(record.err, l.removeStage(record.name))
		}
		if record.err != nil {
			result.err = errors.Join(result.err, record.err)
		}
		return result.operation, result.err
	}
	if record.err != nil {
		return record.operation, record.err
	}
	return l.selectGroupRecord(record.name, record.target)
}

func (l *Log) selectGroupRecord(name, target string) (string, error) {
	defer trace.StartRegion(context.Background(), "wal.authority-select").End()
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

// Consecutive prepared frames already own contiguous ranges in the private
// spool. Write those buffers in one syscall without copying or repacking.
func (w *eventTailWriter) writePreparedGroup(batch [][]byte, offset int64) error {
	if len(batch) == 0 {
		return nil
	}
	w.dirty = true
	defer trace.StartRegion(context.Background(), "wal.event-spool-write").End()
	err := writePostingVectors(w.tail.file, batch, offset)
	if err != nil {
		cause := fmt.Errorf("write WAL event postings: %w", err)
		if errors.Is(err, syscall.ENOSPC) {
			return eventSpoolNoSpace{cause}
		}
		return cause
	}
	return nil
}

func writePostingVectors(f eventSpool, batch [][]byte, offset int64) error {
	if disk, ok := f.(*os.File); ok && len(batch) > 1 {
		var vectors [maxGroup]syscall.Iovec
		defer runtime.KeepAlive(batch)
		for i, data := range batch {
			vectors[i].Base = &data[0]
			vectors[i].SetLen(len(data))
		}
		for remaining := vectors[:len(batch)]; len(remaining) > 0; {
			// Linux takes two native words here. On 64-bit the low
			// word already carries the entire file offset.
			high := uintptr(uint64(offset) >> (bits.UintSize - 1) >> 1)
			n, _, err := syscall.Syscall6(syscall.SYS_PWRITEV, disk.Fd(), uintptr(unsafe.Pointer(&remaining[0])),
				uintptr(len(remaining)), uintptr(offset), high, 0)
			if err == syscall.EINTR {
				continue
			}
			if err != 0 {
				return &os.PathError{Op: "pwritev", Path: disk.Name(), Err: err}
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			offset += int64(n)
			remaining = consumeVectors(remaining, n)
		}
		return nil
	}
	for _, data := range batch {
		n, err := f.WriteAt(data, offset)
		if err != nil {
			return err
		}
		if n != len(data) {
			return io.ErrShortWrite
		}
		offset += int64(n)
	}
	return nil
}
