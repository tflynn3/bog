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

// groupWrite holds the written prefix of an admitted bulk group. The
// writer fence stays held until selection or rollback, and captures still
// see only the previous committed boundary.
type groupWrite struct {
	fenced bool
	fence  *trace.Region
	count  int
	bytes  int64
	err    error
	// Bulk groups can send one prefix to disk while the scheduler
	// continues collecting the rest. WAL I/O joins it before extending
	// the write, while the selector and indexes can prepare independently.
	refill <-chan groupWrite
}

func (w *groupWrite) joinRefill() {
	if w.refill != nil {
		wait := trace.StartRegion(context.Background(), "wal.refill-write-wait")
		prefix := <-w.refill
		wait.End()
		w.finishRefill(prefix)
	}
}

func (w *groupWrite) finishRefill(prefix groupWrite) {
	w.count, w.bytes, w.err, w.refill = prefix.count, prefix.bytes, prefix.err, nil
}

func (w *groupWrite) writePrefix(l *Log, group []*appendRequest) {
	defer trace.StartRegion(context.Background(), "wal.write-during-refill").End()
	l.reserveAppendExtent(group, true)
	w.err = writeGroupFrames(l.f, group)
	if w.err != nil {
		return
	}
	for _, req := range group {
		w.bytes += req.frame.End
	}
	w.count = len(group)
	// Reserve the partial page at the end for the next write. Flushing
	// it now can stall a refill that appends to that same page.
	page := int64(os.Getpagesize())
	start := l.offset - l.offset%page
	end := l.offset + w.bytes
	end -= end % page
	if end > start {
		w.err = l.startGroupWriteback(start, end)
	}
}

// Complete the physical append and arrange writeback before joining the
// staged selector. Captures still use the previous durable boundary.
func (l *Log) writeGroupWAL(write *groupWrite, group []*appendRequest, next int64, tailBase int64,
	written chan<- struct{}, ready <-chan struct{},
) walGroupIO {
	write.joinRefill()
	err := write.err
	if err == nil {
		// The selector can stage while we reserve disk blocks and write frames.
		l.reserveAppendExtent(group, false)
		if remaining := group[write.count:]; len(remaining) != 0 {
			err = writeGroupFrames(l.f, remaining)
		}
	}
	if written != nil {
		close(written)
	}
	if err != nil {
		return walGroupIO{"wal_write", err}
	}
	start, end := l.offset+write.bytes, next-tailBase
	// A small final slice still benefits from early writeback when the
	// preceding pages were sent during refill. Keep the larger threshold
	// for a group that did not start any I/O while it was filling.
	threshold := int64(bulkWritebackBytes)
	if write.count != 0 {
		threshold = bulkFrameBytes
	}
	if ready != nil {
		select {
		case <-ready:
		default:
			// Start writeback during a selector wait. If fdatasync can
			// run immediately, let it submit the dirty range directly.
			if end-start >= threshold {
				if err := l.startGroupWriteback(start, end); err != nil {
					return walGroupIO{"wal_write", err}
				}
			}
			<-ready
		}
	}
	return walGroupIO{"wal_sync", l.syncGroupWAL()}
}

// For a medium group, a single writev followed by fdatasync lets the
// filesystem allocate and flush the extent together. Split writeback pays
// for extra writes and can contend with the append on the same inode.
const bulkWritebackBytes = 2 << 20
const minRefillWriteBytes = 256 << 10

// planGroup checks admission against the selected WAL while ioMu excludes
// replacement. If requested, it assigns logical offsets and ordinals.
func (l *Log) planGroup(group []*appendRequest, frames []Frame) (captureBoundary, bool) {
	if l.s == nil && len(group) > MaxLiveFrames-len(l.frames) {
		return captureBoundary{}, false
	}
	end, ordinal := l.offset+l.authority.TailBase, l.committed.nextOrdinal
	for i, req := range group {
		if end > math.MaxInt64-req.frame.End || req.frame.NextOrdinal > math.MaxUint64-ordinal {
			return captureBoundary{}, false
		}
		nextEnd, nextOrdinal := end+req.frame.End, ordinal+req.frame.NextOrdinal
		if frames != nil {
			frame := req.frame
			frame.Start, frame.End = end, nextEnd
			frame.FirstOrdinal, frame.NextOrdinal = ordinal, nextOrdinal
			frames[i] = frame
		}
		end, ordinal = nextEnd, nextOrdinal
	}
	// An active checkpoint can leave a covered prefix in the same inode.
	// It still counts toward the physical byte ceiling.
	return captureBoundary{end, ordinal}, l.s != nil ||
		end-max(int64(len(magic)), l.authority.TailBase) <= MaxTailBytes
}

// The scheduler holds mu. Try the writer fence without blocking checkpoint
// activation, which takes the same locks in the opposite order.
func (l *Log) prepareRefillWrite(write *groupWrite, ready []*appendRequest) []*appendRequest {
	if write == nil || write.fenced || l.root == nil || l.s != nil || len(ready) < 2 {
		return nil
	}
	group := ready[:appendGroupCount(ready)]
	var bytes int64
	for _, req := range group {
		bytes += req.frame.End
	}
	// Make the prefix large enough to amortize writev and range writeback.
	if bytes < minRefillWriteBytes || !l.ioMu.TryLock() {
		return nil
	}
	if _, ok := l.planGroup(group, nil); !ok {
		l.ioMu.Unlock()
		return nil
	}
	write.fenced = true
	return group
}

func (l *Log) appendGroup(group []*appendRequest, digest groupDigest, write groupWrite) (_ string, err error) {
	// Rollback also covers failures discovered after a prefix has been
	// written during refill, before authority preparation starts.
	dirty := write.count != 0 || write.err != nil || write.refill != nil
	defer func() {
		// A failed preflight can return before the WAL worker starts.
		// Join in that case before truncating or releasing the requests.
		write.joinRefill()
		if dirty && err != nil && !errors.Is(err, ErrUncertain) {
			err = l.rollback(err)
		}
	}()
	if write.err != nil {
		return "wal_write", write.err
	}
	l.mu.Lock()
	poisoned := l.poisoned
	l.mu.Unlock()
	if poisoned != nil {
		return "authority", poisoned
	}
	var prepared [maxGroup]Frame
	frames := prepared[:len(group)]
	boundary, ok := l.planGroup(group, frames)
	if !ok {
		return "admission", ErrCapacity
	}
	a := l.authority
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
		a.CommittedEnd, a.CommittedOrdinal = boundary.end, boundary.nextOrdinal
	}
	dirty = true
	var operation string
	if l.root != nil && len(group) == 1 && l.serialForRawReads.Load() && group[0].options.recentRawQuery() {
		operation, err = l.commitSerialGroup(&a, digest, tail, events, frames, group, boundary.end)
	} else {
		operation, err = l.commitConcurrentGroup(&a, digest, tail, events, frames, group, boundary.end, &write)
	}
	if err != nil {
		return operation, err
	}
	l.publishAppendGroup(a, digest.sum, boundary, tail, events, frames, group)
	return "commit", nil
}

// Only the writer fence can select a group. It joins the WAL data sync,
// private selector sync and derived index preparation before replacing the
// selector and syncing its directory. Even when a handler finished its
// indexes during refill, that work carries no selected offset or ordinal.
// Publish the raw extent, matching indexes and live notifications to the
// same capture boundary before releasing any request.
func (l *Log) publishAppendGroup(a Authority, sum hash.Cloner, boundary captureBoundary, tail *captureFile, events *eventTailWriter,
	frames []Frame, group []*appendRequest,
) {
	defer trace.StartRegion(context.Background(), "wal.publish").End()
	if l.s != nil {
		for _, req := range group {
			l.s.Publish(req.rows)
		}
	}
	l.mu.Lock()
	l.offset, l.suffix, l.authority = boundary.end-a.TailBase, sum, a
	l.committed = boundary
	if l.s == nil {
		for i, frame := range frames {
			l.recentRows.publish(&frame, group[i])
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
		trace.Logf(context.Background(), "wal.committed", "ordinal=%d end=%d frames=%d", boundary.nextOrdinal, boundary.end, len(group))
	}
}

// Join the staged marker, WAL sync, and index preparation on every path.
// The caller publishes only on success.
func (l *Log) commitConcurrentGroup(a *Authority, digest groupDigest, tail *captureFile, events *eventTailWriter,
	frames []Frame, group []*appendRequest, next int64, write *groupWrite,
) (string, error) {
	synced := make(chan walGroupIO, 1)
	var walWritten, recordWritten chan struct{}
	if l.root != nil {
		walWritten, recordWritten = make(chan struct{}), make(chan struct{})
	}
	reuse := l.root != nil && !l.appendSelector.unsupported && l.s == nil &&
		(len(group) >= 4 || l.appendSelector.spare != "")
	// A detached selector already has durable inode metadata. For bulk
	// groups, start WAL sync independently of writing that selector.
	// Retained groups with substantial hashing use the same overlap.
	ready := (<-chan struct{})(recordWritten)
	if reuse && l.appendSelector.spare != "" && next-frames[0].Start >= minExtentGroup ||
		digest.sum != nil && digest.count < len(group) && len(group) > 1 &&
			next-frames[digest.count].Start >= minExtentGroup {
		ready = nil
	}
	tailBase := a.TailBase
	go func() {
		synced <- l.writeGroupWAL(write, group, next, tailBase, walWritten, ready)
	}()
	var staged chan groupRecord
	if l.root != nil {
		// The derived spool is private until publication. Prepare the
		// marker while admitted requests finish their indexes and while
		// the WAL flushes. All three must succeed before selection.
		staged = make(chan groupRecord, 1)
		go func() {
			hashGroup(a, digest, group)
			staged <- l.stageGroupRecord(*a, next, reuse, recordWritten, walWritten)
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
	record, staged := l.prepareGroupRecord(*a, next, false)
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
	return l.selectGroupRecord(record)
}

// Kick large dirty extents after signaling that the data was written. The
// staged selector can flush in parallel without waiting for writeback.
// The later fdatasync supplies the WAL durability barrier.
func (l *Log) startGroupWriteback(start, end int64) error {
	if disk, ok := l.f.(*os.File); ok {
		defer trace.StartRegion(context.Background(), "wal.writeback").End()
		return startWALWriteback(disk, start, end)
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
	reuse        bool
	dataOnly     bool
	walGroupIO
}

func prepareGroupIndexes(tail *captureFile, events *eventTailWriter, frames []Frame, group []*appendRequest) error {
	defer trace.StartRegion(context.Background(), "wal.group-indexes").End()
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
		if err := req.takeIndexes(); err != nil {
			return err
		}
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
	var pending [maxGroup]*appendRequest
	n := 0
	for _, req := range group {
		if req.needsIndexes {
			pending[n] = req
			n++
		}
	}
	if n == 0 {
		return nil
	}
	processors := runtime.GOMAXPROCS(0)
	interactive := pending[0].options.recentRawQuery()
	if interactive && processors > 1 && len(group) < 2*processors {
		// Small commits leave a processor available for lookups and delivery.
		// A wide refill can amortize posting work across all processors while
		// the data and selector sync. Leaving one idle lengthens the time
		// until the entire cohort can refill again after publication.
		processors--
	}
	// Posting preparation overlaps disk I/O. Keep small groups at four
	// workers or fewer. A full group can occupy up to eight workers,
	// amortizing the additional scratch across four batches per worker.
	width := min(processors, n, max(4, n/4))
	var workers sync.WaitGroup
	var failures [maxGroup]error
	build := func(first int) {
		for i := first; i < n; i += width {
			req := pending[i]
			// A queued request may have validated its rows before a
			// mapping or tail replacement. Use the fenced projector.
			req.options.search, req.options.events, req.options.projector = opts.search, opts.events, opts.projector
			if err := req.prepareIndexes(); err != nil {
				failures[i] = err
				return
			}
			if interactive && width == 1 && i+1 < n {
				runtime.Gosched()
			}
		}
	}
	for i := 1; i < width; i++ {
		workers.Go(func() { build(i) })
	}
	build(0)
	workers.Wait()
	return errors.Join(failures[:n]...)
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
		return syncFileData(f)
	}
	return l.f.Sync()
}

func (l *Log) stageGroupRecord(a Authority, offset int64, reuse bool, written chan<- struct{}, walWritten <-chan struct{}) groupRecord {
	record, f := l.prepareGroupRecord(a, offset, reuse)
	close(written)
	if record.err != nil {
		return record
	}
	// A new inode can share the WAL's metadata transaction. A detached
	// selector already has a durable inode and can flush its data while
	// the WAL write is still in flight.
	if !record.dataOnly {
		<-walWritten
	}
	return l.syncGroupRecord(record, f)
}

func (l *Log) prepareGroupRecord(a Authority, offset int64, reuse bool) (groupRecord, *os.File) {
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
	name, f, dataOnly, err := l.prepareAppendSelector(data, reuse)
	return groupRecord{name, target, reuse, dataOnly, walGroupIO{"marker_preparation", err}}, f
}

func (l *Log) syncGroupRecord(record groupRecord, f *os.File) groupRecord {
	defer trace.StartRegion(context.Background(), "wal.authority-sync").End()
	if record.dataOnly {
		if err := errors.Join(syncFileData(f), f.Close()); err != nil {
			record.err = errors.Join(err, l.removeStage(record.name))
			record.name = ""
		}
		return record
	}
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
	return l.selectGroupRecord(record)
}

func (l *Log) selectGroupRecord(record groupRecord) (string, error) {
	defer trace.StartRegion(context.Background(), "wal.authority-select").End()
	if !record.reuse {
		return l.installCommitRecord(record.name, record.target)
	}
	region := trace.StartRegion(context.Background(), "wal.authority-rename")
	err := exchangeAppendSelector(l.dir, record.name, record.target)
	region.End()
	if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EOPNOTSUPP) ||
		errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EPERM) {
		l.appendSelector.unsupported = true
		return l.installCommitRecord(record.name, record.target)
	}
	if err != nil {
		return "marker_rename", errors.Join(ErrUncertain, err)
	}
	region = trace.StartRegion(context.Background(), "wal.directory-sync")
	err = l.syncDir()
	region.End()
	if err != nil {
		return "marker_sync", errors.Join(ErrUncertain, err)
	}
	l.appendSelector.spare = record.name
	return "", nil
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
