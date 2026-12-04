package wal

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"sync"
	"syscall"
	"time"

	"bog/internal/store"
)

// FileIdentity identifies a pinned WAL inode. Compare identities while their
// captures are live. The filesystem can reuse an inode after its last pin.
type FileIdentity struct {
	device uint64
	inode  uint64
}

type captureBoundary struct {
	end         int64
	nextOrdinal uint64
}

// captureFile owns one read-only descriptor shared by the Log, its captures,
// and their in-flight reads. Its mutex protects reference counts and releases.
type captureFile struct {
	f        *os.File
	identity FileIdentity
	base     int64
	events   *eventTail
	search   *frameSearch
	times    frameTimeIndex // append and capture under Log.mu, or private during staging
	drained  chan struct{}
	mu       sync.Mutex
	refs     int
}

func openCaptureFile(dir, writer *os.File, name string) (*captureFile, error) {
	written, err := writer.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat WAL writer: %w", err)
	}
	f, err := openRegular(dir, name, os.O_RDONLY)
	if err != nil {
		return nil, fmt.Errorf("open WAL capture reader: %w", err)
	}
	readable, err := f.Stat()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("stat WAL capture reader: %w", err), f.Close())
	}
	if !os.SameFile(written, readable) {
		return nil, errors.Join(errors.New("WAL identity changed during open"), f.Close())
	}
	return &captureFile{f: f, identity: fileIdentity(readable), refs: 1, drained: make(chan struct{})}, nil
}

func fileIdentity(info os.FileInfo) FileIdentity {
	st := info.Sys().(*syscall.Stat_t)
	return FileIdentity{uint64(st.Dev), st.Ino}
}

func (f *captureFile) release() error {
	f.mu.Lock()
	return f.releaseLocked()
}

// releaseLocked drops a reference and unlocks before closing the descriptor.
func (f *captureFile) releaseLocked() error {
	f.refs--
	last := f.refs == 0
	f.mu.Unlock()
	if last {
		if f.search != nil {
			f.search.release()
		}
		err := errors.Join(f.events.close(), f.f.Close())
		close(f.drained)
		return err
	}
	return nil
}

// Capture pins one published WAL prefix. A capture remains readable after the
// Log closes, until the caller releases it. Copies share the same release.
type Capture struct{ lease *captureLease }

type captureLease struct {
	file     *captureFile
	boundary captureBoundary
	sequence uint64
	frames   []Frame
	events   *eventTail
	eventEnd int64
	bounds   frameBounds
	times    frameTimeIndex
	recent   *recentFrameCache
	released bool // protected by file.mu
}

// Capture selects the latest fully published group without waiting for WAL or
// store I/O. Once acquired, the caller owns the pin and must call Release.
func (l *Log) Capture(ctx context.Context) (*Capture, error) {
	l.mu.Lock()
	c, err := l.captureContextLocked(ctx)
	l.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, errors.Join(err, c.Release())
	}
	return c, nil
}

// CheckpointIntake describes intake at the same observation as a WAL capture.
type CheckpointIntake struct {
	At         time.Time
	LastCommit CommitOutcome
	Pending    bool
	Bulk       bool
	WriterPeak int
}

// CaptureForCheckpoint pairs one fully published head with the state of
// the writers that can move it. The caller owns the returned capture.
func (l *Log) CaptureForCheckpoint(ctx context.Context) (*Capture, CheckpointIntake, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, err := l.captureContextLocked(ctx)
	if err != nil {
		return nil, CheckpointIntake{}, err
	}
	now := time.Now()
	pending, bulk := l.intakeActivityLocked(now)
	return c, CheckpointIntake{
		At: now, LastCommit: l.LastCommitOutcome(), Pending: pending, Bulk: bulk, WriterPeak: l.appendPeak,
	}, nil
}

func (l *Log) captureContextLocked(ctx context.Context) (*Capture, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := l.admissionError(); err != nil {
		return nil, err
	}
	if l.captures == nil {
		return nil, os.ErrClosed
	}
	return l.captureLocked(), nil
}

// WithCapture pairs a committed file and its bounds with caller-owned state
// under the same mutex used for append publication and WAL replacement.
// The callback owns the capture even when it returns an error.
func (l *Log) WithCapture(ctx context.Context, take func(*Capture, Authority) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, err := l.captureContextLocked(ctx)
	if err != nil {
		return err
	}
	return take(c, l.authority)
}

func (l *Log) captureLocked() *Capture {
	f := l.captures
	f.mu.Lock()
	f.refs++
	events := f.events
	events.retain()
	var eventEnd int64
	if events != nil {
		eventEnd = events.end
	}
	f.mu.Unlock()
	return &Capture{lease: &captureLease{
		file: f, boundary: l.committed, sequence: l.authority.Sequence, frames: l.frames, bounds: l.bounds, times: f.times,
		events: events, eventEnd: eventEnd, recent: l.recentRows,
	}}
}

// Cutoff locates an exact whole-frame boundary in the captured tail.
func (c *Capture) Cutoff(ordinal uint64) (int64, bool) {
	i, found := slices.BinarySearchFunc(c.lease.frames, ordinal, func(f Frame, n uint64) int {
		return cmp.Compare(f.NextOrdinal, n)
	})
	if !found {
		return 0, false
	}
	return c.lease.frames[i].End, true
}

// TailBytes counts physical WAL payload space, including any covered prefix
// left in the inode by a checkpoint that reused the tail.
func (c *Capture) TailBytes() int64 {
	return c.CommittedEnd() - max(int64(len(magic)), c.lease.file.base)
}

// PreviousFrameOrdinal is the boundary before the newest frame. An empty
// capture has no such boundary and returns its current ordinal.
func (c *Capture) PreviousFrameOrdinal() uint64 {
	frames := c.lease.frames
	if len(frames) == 0 {
		return c.NextOrdinal()
	}
	return frames[len(frames)-1].FirstOrdinal
}

// ScanCheckpointPrefix validates a whole-frame range against this capture's
// committed metadata. The digest covers the exact bytes passed to the decoder.
// A caller must discard staged rows if any frame or the visitor fails.
func (c *Capture) ScanCheckpointPrefix(ctx context.Context, start, end int64, first, next uint64,
	visit func(uint64, []store.Row) error,
) ([32]byte, error) {
	var digest [32]byte
	if start < max(int64(len(magic)), c.lease.file.base) || end > c.CommittedEnd() || start >= end || first >= next {
		return digest, os.ErrInvalid
	}
	err := c.withCaptureFile(func(input io.ReaderAt) error {
		frames := c.lease.frames
		i := sort.Search(len(frames), func(i int) bool { return frames[i].End > start })
		sum := sha256.New()
		var data []byte
		for pos, ordinal := start, first; ; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if pos == end && ordinal == next {
				sum.Sum(digest[:0])
				return nil
			}
			if i >= len(frames) {
				return fmt.Errorf("checkpoint range is missing a committed frame at %d", pos)
			}
			f := &frames[i]
			if f.Start != pos || f.End > end || f.FirstOrdinal != ordinal || f.NextOrdinal > next {
				return fmt.Errorf("checkpoint range splits a committed frame at %d", pos)
			}
			size := int(f.End - pos)
			if size <= frameHeader || size > store.MaxBatch+frameHeader {
				return fmt.Errorf("invalid checkpoint frame extent at %d", pos)
			}
			if cap(data) < size {
				data = make([]byte, size, min(store.MaxBatch+frameHeader, max(size, 2*cap(data))))
			}
			data = data[:size]
			if err := f.readVerified(input, data); err != nil {
				return err
			}
			rows := make([]store.Row, 0, int(f.NextOrdinal-ordinal))
			if err := store.VisitDecoded(data[frameHeader:], func(row store.Row) error {
				rows = append(rows, row)
				return nil
			}); err != nil {
				return err
			}
			if uint64(len(rows)) != f.NextOrdinal-ordinal {
				return fmt.Errorf("checkpoint WAL ordinal mismatch at %d", pos)
			}
			sum.Write(data)
			if err := visit(ordinal, rows); err != nil {
				return err
			}
			pos, ordinal = f.End, f.NextOrdinal
		}
	})
	return digest, err
}

// CheckpointOrdinal returns the newest whole frame ending by offset. If
// even the first uncovered frame is larger, it returns that frame's end.
func (c *Capture) CheckpointOrdinal(covered, offset int64) uint64 {
	frames := c.lease.frames
	first := sort.Search(len(frames), func(i int) bool { return frames[i].End > covered })
	if first == len(frames) {
		return c.NextOrdinal()
	}
	last := sort.Search(len(frames), func(i int) bool { return frames[i].End > offset })
	return frames[max(first, last-1)].NextOrdinal
}

func (c *Capture) framesInRange(start, end time.Time, work *store.QueryWork) ([]Frame, error) {
	frames := c.lease.frames
	if !c.lease.bounds.unordered {
		if err := work.Charge(c.SeekWork()); err != nil {
			return nil, err
		}
		lo := sort.Search(len(frames), func(i int) bool { return !frames[i].MaxTime.Before(start) })
		hi := lo + sort.Search(len(frames)-lo, func(i int) bool { return !frames[lo+i].MinTime.Before(end) })
		frames = frames[lo:hi]
	}
	return frames, nil
}

// Scan visits the captured frames selected by allow, in append order.
func (c *Capture) Scan(start, end time.Time, allow func(Frame) (bool, error), visit func(uint64, store.Row) error) error {
	return c.withCaptureFile(func(input io.ReaderAt) error {
		frames, err := c.framesInRange(start, end, nil)
		if err != nil {
			return err
		}
		reader := frameRowReader{input: input}
		for i := range frames {
			frame := &frames[i]
			selected, err := allow(*frame)
			if err != nil {
				return err
			}
			if !selected {
				continue
			}
			if err := reader.scan(frame, visit); err != nil {
				return err
			}
		}
		return nil
	})
}

type frameRowReader struct {
	input   io.ReaderAt
	header  [frameHeader]byte
	payload []byte
}

func (r *frameRowReader) scan(frame *Frame, visit func(uint64, store.Row) error) error {
	input := io.NewSectionReader(r.input, frame.Start, frame.End-frame.Start)
	if err := readFrame(input, frame.Start, frame.End, &r.header, &r.payload); err != nil {
		return err
	}
	next := frame.FirstOrdinal
	return store.VisitDecoded(r.payload, func(row store.Row) error {
		err := visit(next, row)
		next++
		return err
	})
}

func (c *Capture) withCaptureFile(scan func(io.ReaderAt) error) (err error) {
	f := c.lease.file
	f.mu.Lock()
	if c.lease.released {
		f.mu.Unlock()
		return os.ErrClosed
	}
	f.refs++
	f.mu.Unlock()
	defer func() {
		if closeErr := f.release(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	input := logicalReader{f.f, f.base}
	return scan(input)
}

// Identity returns the identity of the pinned file.
func (c *Capture) Identity() FileIdentity { return c.lease.file.identity }

// CommittedEnd is the exclusive absolute byte boundary of this capture.
func (c *Capture) CommittedEnd() int64 { return c.lease.boundary.end }

// NextOrdinal is the zero-based append ordinal of the first row after the capture.
func (c *Capture) NextOrdinal() uint64 { return c.lease.boundary.nextOrdinal }

// ReadAt reads at an absolute offset, including the WAL header at offset zero.
// Reads that cross CommittedEnd return the captured bytes and io.EOF.
func (c *Capture) ReadAt(p []byte, off int64) (n int, err error) {
	f := c.lease.file
	f.mu.Lock()
	if c.lease.released {
		f.mu.Unlock()
		return 0, os.ErrClosed
	}
	if off < f.base {
		f.mu.Unlock()
		return 0, fmt.Errorf("WAL capture offset %d: %w", off, os.ErrInvalid)
	}
	end := c.CommittedEnd()
	if off > end || off == end && len(p) != 0 {
		f.mu.Unlock()
		return 0, io.EOF
	}
	if len(p) == 0 {
		f.mu.Unlock()
		return 0, nil
	}
	f.refs++
	f.mu.Unlock()
	defer func() {
		if closeErr := f.release(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	if remaining := end - off; int64(len(p)) > remaining {
		n, err := f.f.ReadAt(p[:remaining], off-f.base)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return f.f.ReadAt(p, off-f.base)
}

// Release surrenders the pin. Reads already admitted can finish.
func (c *Capture) Release() error {
	f := c.lease.file
	f.mu.Lock()
	if c.lease.released {
		f.mu.Unlock()
		return nil
	}
	c.lease.released = true
	return errors.Join(f.releaseLocked(), c.lease.events.close())
}

// ScanBounds observes the current index bounds without taking a file pin.
func (l *Log) ScanBounds() (frameBytes, lineBytes int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bounds.frameBytes, l.bounds.lineBytes
}

// ScanBoundsInRange estimates an uncaptured range without taking a file pin.
// Consumers must check their reservation against the captured view.
func (l *Log) ScanBoundsInRange(start, end time.Time) (frameBytes, lineBytes int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bounds.forRange(start, end)
}

func (c *Capture) Ordered() bool { return !c.lease.bounds.unordered }
