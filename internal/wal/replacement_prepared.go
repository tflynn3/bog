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
	"sort"
)

// Limit the work added to the writer fence by commits made during staging.
const (
	replacementDeltaBytes  = 8 << 20
	replacementDeltaFrames = 64
)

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
	buffer      []byte
	guard       string
	installed   bool
	uncertain   bool
	selected    bool
}

func (l *Log) PrepareReplacement(ctx context.Context, a Authority, predecessor string) (_ *PreparedReplacement, err error) {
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
	p.sum = sha256.New().(hash.Cloner)
	p.buffer = make([]byte, 128<<10)
	p.a.CommittedEnd, p.a.CommittedOrdinal = a.CoveredOffset, a.NextOrdinal
	if err := p.extend(ctx, p.source, prefixEnd, prefixOrdinal); err != nil {
		return nil, err
	}
	if prefixDigest != hex.EncodeToString(p.sum.Sum(nil)) {
		return nil, errors.New("copied WAL suffix differs from verified suffix")
	}
	if err := p.extend(ctx, p.source, p.source.CommittedEnd(), p.source.NextOrdinal()); err != nil {
		return nil, err
	}
	if err := p.writer.Sync(); err != nil {
		return nil, err
	}
	if err := l.dir.Sync(); err != nil {
		return nil, err
	}
	return p, nil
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
	// Validate exact committed frames while copying once. readFrame checks
	// the header and CRC, and the owner digest binds the payload to metadata.
	dst := io.MultiWriter(p.writer, p.sum)
	return c.withCaptureFile(func(input io.ReaderAt) error {
		var header [frameHeader]byte
		var payload []byte
		r := io.NewSectionReader(input, start, end-start)
		for _, frame := range all[i:j] {
			if err := ctx.Err(); err != nil {
				return err
			}
			if frame.Start != start || frame.FirstOrdinal != next || frame.End > end {
				return errors.New("replacement suffix is discontinuous")
			}
			if err := readFrame(r, start, frame.End, &header, &payload); err != nil {
				return err
			}
			if frame.End-start != frameHeader+int64(len(payload)) || sha256.Sum256(payload) != frame.payloadDigest {
				return fmt.Errorf("copied WAL frame differs from committed frame at %d", start)
			}
			if err := writeAll(dst, header[:]); err != nil {
				return err
			}
			if err := writeAll(dst, payload); err != nil {
				return err
			}
			start, next = frame.End, frame.NextOrdinal
		}
		if start != end || next != ordinal {
			return errors.New("copied WAL suffix boundary mismatch")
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
			p.reader.times.add(frame, p.frames[:i])
			p.reader.search.retain(frame.search)
			p.reader.search.retainRequest(frame.requests)
		}
		p.a.CommittedEnd, p.a.CommittedOrdinal = end, ordinal
		return nil
	})
}

// Select runs under the writer fence and publishes only a bounded delta.
// beforePublish takes the caller's catalog lock after durable selection.
func (r *Replacement) SelectPrepared(ctx context.Context, p *PreparedReplacement, prepare func() error, beforePublish func()) (_ RetiredTail, err error) {
	l := r.l
	if p == nil || p.log != l || p.selected {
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
		if err := p.extend(ctx, c, c.CommittedEnd(), c.NextOrdinal()); err != nil {
			return RetiredTail{}, err
		}
		if err := p.writer.Sync(); err != nil {
			return RetiredTail{}, err
		}
	}
	p.a.SuffixSHA256 = hex.EncodeToString(p.sum.Sum(nil))
	if p.events != nil {
		p.events.tail.end = p.events.next
	}
	if p.predecessor.Version == 0 {
		// Keep the guard allocation paired with the first authority
		// publication. A refusal leaves the ordinary WAL selected.
		p.guard, err = l.writeStaged(walStagePrefix, []byte(authorityGuard))
		if err != nil {
			return RetiredTail{}, err
		}
	}
	if err := l.installTailAuthority(ctx, p.a, p.guard, prepare); err != nil {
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
	return l.publishTail(p.a, p.writer, p.reader, p.sum, p.frames, p.bounds)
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
	if err := p.extend(ctx, c, c.CommittedEnd(), c.NextOrdinal()); err != nil {
		p.selected = true // A failed copy cannot be resumed.
		return err
	}
	if err := p.writer.Sync(); err != nil {
		p.selected = true
		return err
	}
	return nil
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
	if bounded && (l.committed.end-p.a.CommittedEnd > replacementDeltaBytes ||
		len(l.frames)-sort.Search(len(l.frames), func(i int) bool { return l.frames[i].End > p.a.CommittedEnd }) > replacementDeltaFrames) {
		return nil, ErrReplacementDelta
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
	return errors.Join(err, p.source.Release())
}
