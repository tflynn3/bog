//go:build linux

package wal

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"runtime/trace"
	"sort"
	"syscall"

	"bog/internal/store"
)

// Limit the work added to the writer fence by commits made during staging.
// One full group of typical bulk requests can exceed a single MaxBatch.
// An advance that reuses its inode can verify more because it needs neither
// a suffix copy nor a second data sync.
const (
	replacementDeltaBytes      = 8 << 20
	replacementReuseDeltaBytes = 16 << 20
	replacementDeltaFrames     = maxGroup
	replacementCopyBytes       = 1 << 20
	replacementWriteback       = 16 << 20
	retainedPrefixBytes        = MaxTailBytes / 2
)

// TailRebaseBytes is the physical size at which a prepared replacement
// copies the surviving suffix to a fresh inode instead of reusing the tail.
const TailRebaseBytes = MaxTailBytes * 3 / 4

var ErrReplacementStale = errors.New("WAL checkpoint predecessor changed")

// ErrReplacementDelta means staging is valid but more committed frames
// must be copied before another attempt at the writer fence.
var ErrReplacementDelta = errors.New("WAL replacement delta exceeds publication budget")

// PreparedReplacement owns a private successor and a pin on the source tail.
// Its exclusive owner must call Close, including after Select. Log.Close
// waits for this lease before closing the directory.
type PreparedReplacement struct {
	log         *Log
	source      *Capture
	predecessor Authority
	a           Authority
	writer      *os.File
	reader      *captureFile
	events      *eventTailWriter
	sum         hash.Cloner
	frames      []Frame
	bounds      frameBounds
	times       frameTimeIndex
	buffer      []byte
	writeback   int64
	noWriteback bool
	guard       string
	marker      string // Synced private selector for p.a's current boundary.
	installed   bool
	uncertain   bool
	selected    bool
}

func (l *Log) PrepareReplacement(ctx context.Context, a Authority, predecessor string) (*PreparedReplacement, error) {
	if a.SuffixSHA256 == "" {
		return nil, os.ErrInvalid
	}
	return l.prepareReplacement(ctx, a, predecessor, nil, false)
}

// PrepareCapturedReplacement verifies and hashes the remainder of the same
// capture used to build the checkpoint. It also stages any newer committed
// frames. An active advance can keep a bounded covered prefix in the inode.
// If the generation is still being built, BindGeneration supplies its ID
// before selection.
func (l *Log) PrepareCapturedReplacement(ctx context.Context, a Authority, predecessor string, capture *Capture, active bool) (*PreparedReplacement, error) {
	if capture == nil {
		return nil, os.ErrInvalid
	}
	a.SuffixSHA256 = ""
	return l.prepareReplacement(ctx, a, predecessor, capture, active)
}

// BindGeneration associates a staged tail with the finished manifest. It
// does not change the cutoff or any bytes previously read from the capture.
func (p *PreparedReplacement) BindGeneration(generation string) error {
	if p.log == nil || p.selected || p.a.Generation != "" || !digestText(generation, sha256.Size) {
		return os.ErrInvalid
	}
	p.a.Generation = generation
	return nil
}

func (l *Log) prepareReplacement(ctx context.Context, a Authority, predecessor string, capture *Capture, active bool) (_ *PreparedReplacement, err error) {
	l.mu.Lock()
	if err := l.admissionError(); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	selected := l.authority
	if l.replacing || l.captures == nil || selected.Generation != predecessor ||
		selected.Sequence == ^uint64(0) || a.Sequence != selected.Sequence+1 ||
		a.CoveredOffset < max(int64(len(magic)), selected.CoveredOffset) ||
		a.CommittedEnd < a.CoveredOffset || a.CommittedEnd > l.committed.end {
		l.mu.Unlock()
		return nil, ErrReplacementStale
	}
	if capture != nil {
		file := capture.lease.file
		file.mu.Lock()
		live := !capture.lease.released
		file.mu.Unlock()
		if !live || file != l.captures || capture.lease.events != file.events || capture.lease.sequence != selected.Sequence ||
			a.CommittedEnd != capture.CommittedEnd() || a.CommittedOrdinal != capture.NextOrdinal() {
			l.mu.Unlock()
			return nil, ErrReplacementStale
		}
	}
	l.initCond()
	l.replacing = true
	p := &PreparedReplacement{log: l, source: l.captureLocked(), predecessor: selected, a: a}
	l.mu.Unlock()
	defer func() {
		if err != nil {
			err = errors.Join(err, p.Close())
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefixEnd, prefixDigest, prefixOrdinal := a.CommittedEnd, a.SuffixSHA256, a.CommittedOrdinal
	if a.CoveredOffset > p.source.lease.file.base {
		off, ok := p.source.Cutoff(a.NextOrdinal)
		if !ok || off != a.CoveredOffset {
			return nil, errors.New("replacement cutoff is not a committed frame boundary")
		}
	}
	if active && selected.Version == 2 && a.CoveredOffset-selected.TailBase <= retainedPrefixBytes &&
		p.source.TailBytes() < TailRebaseBytes {
		p.a.Version, p.a.Tail, p.a.TailBase = selected.Version, selected.Tail, selected.TailBase
		p.a.TailDevice, p.a.TailInode = selected.TailDevice, selected.TailInode
		if err := p.prepareSuffix(ctx, prefixEnd, prefixDigest, prefixOrdinal); err != nil {
			return nil, err
		}
		return p, nil
	}
	var nonce [stageIDSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	name := tailPrefix + hex.EncodeToString(nonce[:])
	p.writer, err = openRegular(l.dir, name, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if err != nil {
		if pathErr, ok := err.(*os.PathError); !ok || pathErr.Op != "openat" {
			err = errors.Join(err, l.removeStage(name))
		}
		return nil, err
	}
	p.a.Tail, p.a.Version, p.a.TailBase = name, 2, a.CoveredOffset
	if err := p.writer.Chmod(0600); err != nil {
		return nil, err
	}
	p.reader, err = openCaptureFile(l.dir, p.writer, name)
	if err != nil {
		return nil, err
	}
	p.reader.base, p.reader.search = a.CoveredOffset, new(frameSearch)
	p.a.TailDevice, p.a.TailInode = p.reader.identity.device, p.reader.identity.inode
	if p.source.lease.events != nil {
		p.reader.events, err = l.openEventTail()
		if err != nil {
			return nil, err
		}
		p.events = &eventTailWriter{tail: p.reader.events}
	}
	if err := p.prepareSuffix(ctx, prefixEnd, prefixDigest, prefixOrdinal); err != nil {
		return nil, err
	}
	if err := l.dir.Sync(); err != nil {
		return nil, err
	}
	if selected.Version == 0 {
		// Allocate and sync the first selection's guard alongside the
		// staged tail. Its name stays private until authority is durable.
		stage := trace.StartRegion(ctx, "checkpoint.prepare-guard")
		p.guard, err = l.writeStaged(walStagePrefix, []byte(authorityGuard))
		stage.End()
		if err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *PreparedReplacement) prepareSuffix(ctx context.Context, prefixEnd int64, prefixDigest string, prefixOrdinal uint64) error {
	p.sum = sha256.New().(hash.Cloner)
	p.a.CommittedEnd, p.a.CommittedOrdinal = p.a.CoveredOffset, p.a.NextOrdinal
	if prefixDigest != "" {
		if err := p.extend(ctx, p.source, prefixEnd, prefixOrdinal); err != nil {
			return err
		}
		if prefixDigest != hex.EncodeToString(p.sum.Sum(nil)) {
			return errors.New("replacement WAL suffix differs from verified suffix")
		}
	}
	if err := p.extend(ctx, p.source, p.source.CommittedEnd(), p.source.NextOrdinal()); err != nil {
		return err
	}
	return p.sync(ctx)
}

func (p *PreparedReplacement) extend(ctx context.Context, c *Capture, end int64, ordinal uint64) error {
	start, next := p.a.CommittedEnd, p.a.CommittedOrdinal
	if end < start || ordinal < next || end-p.a.CoveredOffset > MaxTailBytes {
		return ErrCapacity
	}
	all := c.lease.frames
	i := sort.Search(len(all), func(i int) bool { return all[i].End > start })
	j := sort.Search(len(all), func(i int) bool { return all[i].Start >= end })
	if len(p.frames)+j-i > MaxLiveFrames {
		return ErrCapacity
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.copy-suffix", "bytes=%d frames=%d committed=%d reused_tail=%t", end-start, j-i, ordinal, p.writer == nil)
	}
	defer trace.StartRegion(ctx, "checkpoint.copy-suffix").End()
	return c.withCaptureFile(func(input io.ReaderAt) error {
		if err := p.copyFrames(ctx, input, all[i:j], start, next, end, ordinal); err != nil {
			return err
		}
		first := len(p.frames)
		p.frames = append(p.frames, all[i:j]...)
		if p.events != nil {
			if err := copySuffixPostings(ctx, p.frames[first:], c.lease, p.events, p.buffer); err != nil {
				return err
			}
		}
		for i := first; i < len(p.frames); i++ {
			frame := p.frames[i]
			var prev *Frame
			if i != 0 {
				prev = &p.frames[i-1]
			}
			p.bounds.add(frame, prev)
			p.times.add(frame, p.frames[:i])
			if p.reader != nil {
				p.reader.search.retain(frame.search)
				p.reader.search.retainRequest(frame.requests)
			}
		}
		p.a.CommittedEnd, p.a.CommittedOrdinal = end, ordinal
		return nil
	})
}

// Read and write whole-frame runs to keep large suffix rebases sequential.
// The published fingerprint verifies each frame against its captured metadata.
func (p *PreparedReplacement) copyFrames(ctx context.Context, input io.ReaderAt, frames []Frame,
	start int64, next uint64, end int64, ordinal uint64,
) error {
	for len(frames) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		count := 1
		for count < len(frames) && frames[count].End-start <= replacementCopyBytes {
			count++
		}
		size := frames[count-1].End - start
		if size < frameHeader || size > end-start || size > max(replacementCopyBytes, store.MaxBatch+frameHeader) {
			return errors.New("invalid replacement suffix extent")
		}
		if int(size) > len(p.buffer) {
			p.buffer = make([]byte, max(replacementCopyBytes, int(size)))
		}
		chunk := p.buffer[:size]
		n, err := input.ReadAt(chunk, start)
		if err != nil {
			return err
		}
		if n != len(chunk) {
			return io.ErrUnexpectedEOF
		}
		part := chunk
		for _, frame := range frames[:count] {
			length := frame.End - start
			if frame.Start != start || frame.FirstOrdinal != next || length < frameHeader || length > int64(len(part)) {
				return errors.New("replacement suffix is discontinuous")
			}
			if !frame.fingerprint.matches(part[:length]) {
				// Diagnose a malformed header only after an integrity
				// failure. The usual path verifies the complete extent
				// against the frame that was admitted or recovered.
				if _, err := framePayloadLength(part[:frameHeader], start, frame.End); err != nil {
					return err
				}
				return fmt.Errorf("copied WAL frame differs from committed frame at %d", start)
			}
			part = part[length:]
			start, next = frame.End, frame.NextOrdinal
		}
		if err := writeAll(p.sum, chunk); err != nil {
			return err
		}
		if p.writer != nil {
			if err := writeAll(p.writer, chunk); err != nil {
				return err
			}
			if err := p.startWriteback(start - p.a.CoveredOffset); err != nil {
				return err
			}
		}
		frames = frames[count:]
	}
	if start != end || next != ordinal {
		return errors.New("copied WAL suffix boundary mismatch")
	}
	return nil
}

func (p *PreparedReplacement) startWriteback(end int64) error {
	if p.noWriteback || end-p.writeback < replacementWriteback {
		return nil
	}
	// Linux SYNC_FILE_RANGE_WRITE starts writeback while subsequent chunks
	// are read and checked. The final file and directory syncs still decide
	// durability, including on filesystems without range writeback.
	const write = 2
	for {
		switch err := syscall.SyncFileRange(int(p.writer.Fd()), p.writeback, end-p.writeback, write); err {
		case nil:
			p.writeback = end
			return nil
		case syscall.EINTR:
			continue
		case syscall.ENOSYS, syscall.EOPNOTSUPP, syscall.EINVAL:
			p.noWriteback = true
			return nil
		default:
			return fmt.Errorf("start replacement WAL writeback: %w", err)
		}
	}
}

func (p *PreparedReplacement) sync(ctx context.Context) error {
	if p.writer == nil {
		// The selected writer has already synced every retrieved frame.
		return nil
	}
	defer trace.StartRegion(ctx, "checkpoint.sync-suffix").End()
	if err := p.writer.Sync(); err != nil {
		return err
	}
	p.writeback = p.a.CommittedEnd - p.a.CoveredOffset
	return nil
}

// Select runs under the writer fence and publishes only a bounded delta.
// beforePublish takes the caller's catalog lock after durable selection.
func (r *Replacement) SelectPrepared(ctx context.Context, p *PreparedReplacement, prepare func() error, beforePublish func()) (_ RetiredTail, err error) {
	l := r.l
	if p == nil || p.log != l || p.selected || !digestText(p.a.Generation, sha256.Size) {
		return RetiredTail{}, os.ErrInvalid
	}
	c, err := p.captureDelta(true)
	if err != nil {
		return RetiredTail{}, err
	}
	p.selected = true
	defer func() { err = errors.Join(err, c.Release()) }()
	if err := ctx.Err(); err != nil {
		return RetiredTail{}, err
	}
	if p.a.CommittedEnd == c.CommittedEnd() && p.a.CommittedOrdinal != c.NextOrdinal() {
		return RetiredTail{}, ErrReplacementStale
	}
	if p.a.CommittedEnd < c.CommittedEnd() {
		if err := p.discardMarker(); err != nil {
			return RetiredTail{}, err
		}
		if err := p.extend(ctx, c, c.CommittedEnd(), c.NextOrdinal()); err != nil {
			return RetiredTail{}, err
		}
		if err := p.sync(ctx); err != nil {
			return RetiredTail{}, err
		}
	}
	p.a.SuffixSHA256 = hex.EncodeToString(p.sum.Sum(nil))
	if p.events != nil {
		p.events.tail.end = p.events.next
	}
	if p.writer == nil {
		info, err := l.root.Lstat(p.a.Tail)
		if err != nil {
			return RetiredTail{}, err
		}
		if !info.Mode().IsRegular() || fileIdentity(info) != c.Identity() {
			return RetiredTail{}, errors.New("selected WAL tail changed identity")
		}
	}
	if err := p.installAuthority(ctx, prepare); err != nil {
		if errors.Is(err, ErrUncertain) {
			p.uncertain = true
			l.Fence(err)
		}
		return RetiredTail{}, err
	}
	if beforePublish != nil {
		beforePublish()
	}
	p.installed = true
	if p.writer == nil {
		l.mu.Lock()
		l.authority, l.suffix = p.a, p.sum
		l.frames, l.bounds, l.captures.times = p.frames, p.bounds, p.times
		l.mu.Unlock()
		return RetiredTail{Drained: noRetiredTail}, nil
	}
	p.reader.times = p.times
	return l.publishTail(p.a, p.writer, p.reader, p.sum, p.frames, p.bounds)
}

func (p *PreparedReplacement) installAuthority(ctx context.Context, prepare func() error) error {
	if p.marker == "" {
		return p.log.installTailAuthority(ctx, p.a, p.guard, prepare)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if prepare != nil {
		if err := prepare(); err != nil {
			return err
		}
	}
	// Recheck the boundary under the fence before selecting a staged
	// selector. The first publication installs its guard afterward.
	if _, err := p.log.installCommitRecord(p.marker, AuthorityName); err != nil {
		return err
	}
	p.marker = ""
	return p.log.installAuthorityGuard(p.guard)
}

func (p *PreparedReplacement) discardMarker() error {
	if p.marker == "" {
		return nil
	}
	if err := p.log.removeStage(p.marker); err != nil {
		return err
	}
	p.marker = ""
	return nil
}

// CatchUp stages a newer committed boundary without holding the writer fence.
func (p *PreparedReplacement) CatchUp(ctx context.Context) (err error) {
	if p.log == nil || p.selected {
		return os.ErrInvalid
	}
	c, err := p.captureDelta(false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Release()) }()
	if c.CommittedEnd() != p.a.CommittedEnd || c.NextOrdinal() != p.a.CommittedOrdinal {
		if err := p.discardMarker(); err != nil {
			return err
		}
		if err := p.extend(ctx, c, c.CommittedEnd(), c.NextOrdinal()); err != nil {
			p.selected = true // A failed copy cannot be resumed.
			return err
		}
		if err := p.sync(ctx); err != nil {
			p.selected = true
			return err
		}
	}
	return p.stageMarker(ctx)
}

func (p *PreparedReplacement) stageMarker(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.a.Generation == "" || p.marker != "" || p.log.AppendPending() {
		return nil
	}
	defer trace.StartRegion(ctx, "checkpoint.stage-selector").End()
	p.a.SuffixSHA256 = hex.EncodeToString(p.sum.Sum(nil))
	wire, err := encodeAuthority(p.a)
	if err != nil {
		return err
	}
	p.marker, err = p.log.writeStaged(markerStagePrefix, wire)
	return err
}

func (p *PreparedReplacement) captureDelta(bounded bool) (*Capture, error) {
	l := p.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.admissionError(); err != nil {
		return nil, err
	}
	if l.captures != p.source.lease.file || l.captures.events != p.source.lease.events ||
		l.authority.Sequence != p.predecessor.Sequence || l.authority.Generation != p.predecessor.Generation ||
		l.committed.end < p.a.CommittedEnd || l.committed.nextOrdinal < p.a.CommittedOrdinal {
		return nil, ErrReplacementStale
	}
	if bounded {
		bytes := l.committed.end - p.a.CommittedEnd
		frames := len(l.frames) - sort.Search(len(l.frames), func(i int) bool { return l.frames[i].End > p.a.CommittedEnd })
		limit := int64(replacementDeltaBytes)
		if p.writer == nil {
			limit = replacementReuseDeltaBytes
		}
		if p.marker != "" {
			// The ready selector can usually be installed directly. If
			// a new burst invalidated it, keep the expensive copy and
			// resync outside the fence. CatchUp can then select against
			// a newer boundary using the normal delta budget if busy.
			limit = replacementCopyBytes
		}
		if bytes > limit || frames > replacementDeltaFrames {
			return nil, fmt.Errorf("%w: %d bytes in %d frames", ErrReplacementDelta, bytes, frames)
		}
	}
	return l.captureLocked(), nil
}

func (p *PreparedReplacement) Close() (err error) {
	l := p.log
	if l == nil {
		return nil
	}
	p.log = nil
	defer func() {
		l.mu.Lock()
		l.replacing = false
		l.cond.Broadcast()
		l.mu.Unlock()
	}()
	if !p.installed && p.writer != nil {
		err = p.writer.Close()
		if p.reader != nil {
			err = errors.Join(err, p.reader.release())
		}
		if !p.uncertain {
			err = errors.Join(err, l.removeStage(p.a.Tail))
			if p.guard != "" {
				err = errors.Join(err, l.removeStage(p.guard))
			}
			err = errors.Join(err, l.dir.Sync())
		}
	}
	if !p.uncertain && p.marker != "" {
		err = errors.Join(err, l.removeStage(p.marker))
	}
	return errors.Join(err, p.source.Release())
}
