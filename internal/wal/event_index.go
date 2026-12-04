package wal

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// ErrEventIndexNoSpace identifies spool creation or posting writes that ran
// out of space and whose cleanup succeeded.
var ErrEventIndexNoSpace = errors.New("no space to rebuild WAL event index")

type eventSpoolNoSpace struct{ error }

func (err eventSpoolNoSpace) Unwrap() error { return err.error }

type eventSpool interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Truncate(int64) error
}

// The selected WAL and each capture own separate references to the spool.
// A mapping change can retire postings without retiring the raw WAL inode.
type eventTail struct {
	file eventSpool
	end  int64 // first unused byte, under the WAL I/O mutex
	refs atomic.Int64
}

func (l *Log) openEventTail() (*eventTail, error) {
	return openEventTail(l.dir, l.root)
}

func openEventTail(dir *os.File, root *os.Root) (*eventTail, error) {
	var nonce [stageIDSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	name := walStagePrefix + hex.EncodeToString(nonce[:])
	f, err := openRegular(dir, name, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if err != nil {
		if pathErr, ok := err.(*os.PathError); !ok || pathErr.Op != "openat" {
			// Validation after exclusive creation closed the descriptor.
			return nil, errors.Join(err, removeStage(root, name))
		}
		return nil, eventSpoolCreateError(err)
	}
	// A process exit releases the spool. Normal WAL staging recovery also
	// recognizes the name if the process dies before unlink.
	if err := errors.Join(f.Chmod(0600), removeStage(root, name)); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	tail := &eventTail{file: f}
	tail.refs.Store(1)
	return tail, nil
}

func eventSpoolCreateError(err error) error {
	// openRegular also validates the new file and can join validation and
	// close errors. Only its direct openat failure is a creation failure.
	if pathErr, ok := err.(*os.PathError); ok && pathErr.Op == "openat" && pathErr.Err == syscall.ENOSPC {
		return eventSpoolNoSpace{err}
	}
	return err
}

func (t *eventTail) close() error {
	if t == nil || t.refs.Add(-1) != 0 {
		return nil
	}
	return t.file.Close()
}

func (t *eventTail) retain() {
	if t != nil {
		t.refs.Add(1)
	}
}

// EnableEventSearch rebuilds the derived index for the selected, validated
// suffix. It serializes with append, replacement, and descriptor shutdown,
// while raw captures can proceed during the rebuild. Existing captures keep
// their original frames and scan bounds. ErrEventIndexNoSpace marks a clean
// space refusal. Clean cancellation returns ctx.Err() directly.
func (l *Log) EnableEventSearch(ctx context.Context) error {
	return l.enableEventSearch(ctx, l.openEventTail)
}

// EnableEventSearchIn rebuilds private derived postings on a different
// pinned filesystem. The caller holds that directory's owner lock.
func (l *Log) EnableEventSearchIn(ctx context.Context, root *os.Root, dir *os.File) error {
	return l.enableEventSearch(ctx, func() (*eventTail, error) { return openEventTail(dir, root) })
}

func (l *Log) enableEventSearch(ctx context.Context, openTail func() (*eventTail, error)) (err error) {
	l.ioMu.Lock()
	defer l.ioMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.captures != nil && l.captures.events != nil {
		return errors.New("WAL event index already enabled")
	}
	// The owner reference stays live under ioMu. Check cancellation during
	// preparation and again at publication so a clean cancellation is returned
	// directly and can be distinguished from a failure joined with cleanup.
	c, err := l.Capture(context.WithoutCancel(ctx))
	if err != nil {
		return err
	}
	var tail *eventTail
	defer func() {
		cleanupErr := errors.Join(tail.close(), c.Release())
		if cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		} else if _, ok := err.(eventSpoolNoSpace); ok {
			err = fmt.Errorf("%w: %w", ErrEventIndexNoSpace, err)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	tail, err = openTail()
	if err != nil {
		return err
	}

	frames := append([]Frame(nil), c.lease.frames...)
	writer := eventTailWriter{tail: tail, projector: l.projector}
	var eventFrames, eventRowBytes int
	var header [frameHeader]byte
	var payload []byte
	for i := range frames {
		if err := ctx.Err(); err != nil {
			return err
		}
		f := &frames[i]
		if err := readFrame(io.NewSectionReader(c, f.Start, f.End-f.Start), f.Start, f.End, &header, &payload); err != nil {
			return err
		}
		if err := writer.index(f, payload, nil); err != nil {
			return err
		}
		if f.eventCount != 0 {
			eventFrames++
			eventRowBytes = max(eventRowBytes, f.eventRowBytes)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := l.admissionError(); err != nil {
		return err
	}
	tail.end = writer.next
	l.frames, l.captures.events = frames, tail
	l.bounds.eventFrames, l.bounds.eventRowBytes = eventFrames, eventRowBytes
	tail = nil // Ownership transferred to l.captures.
	return nil
}

// A writer reuses its scratch across frames. Neither a failed append nor a
// failed tail replacement can publish its prepared posting ranges.
type eventTailWriter struct {
	ctx       context.Context
	projector *ingest.EventProjector
	tail      *eventTail
	next      int64
	rows      []ingest.Posting
	dirty     bool
}

func (w *eventTailWriter) index(f *Frame, payload []byte, batch *preparedBatch) error {
	// Rebuilt postings use the full layout, including for a frame copied
	// from a capture that had compact postings under a previous mapping.
	f.shortEventTimes = false
	var err error
	w.rows, f.eventRowBytes, err = collectFramePostings(w.ctx, w.projector, w.rows[:0], payload, batch, f.NextOrdinal-f.FirstOrdinal, 0)
	if err != nil {
		return err
	}
	ingest.SortPostings(w.rows)
	return w.write(f, w.rows)
}

// collectFramePostings stores ordinals relative to the frame. Each NDJSON
// record contributes at most MaxEventPostings fixed-size records to the
// private spool, whose backing is bounded by the admitted WAL suffix.
// The speculative limit bounds per-request backing independently. A zero
// limit is used for the owner's scratch for one store.MaxBatch frame.
func collectFramePostings(ctx context.Context, projector *ingest.EventProjector, postings []ingest.Posting,
	payload []byte, batch *preparedBatch, count uint64, limit int,
) ([]ingest.Posting, int, error) {
	var ordinal uint64
	var rowBytes int
	var projections ingest.ProjectionBatch
	appendEvent := func(event ingest.OCSFEvent, stamp time.Time, ordinal uint64, off int, line []byte) error {
		rowBytes = max(rowBytes, len(line))
		postings = event.AppendTailPostings(postings, stamp, ordinal,
			uint32(off), uint32(len(line)), crc32.Checksum(line, table))
		if limit != 0 && len(postings) > limit {
			return errPreparedPostingsLimit
		}
		return nil
	}
	if batch != nil && batch.records.RecordCount() != 0 {
		if uint64(len(batch.rows)) != count {
			return nil, 0, errors.New("event index frame ordinal mismatch")
		}
		for i, row := range batch.rows {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
			}
			event, ok := projections.Project(projector, row.Line)
			if !ok {
				continue
			}
			// Only projected rows need a raw locator and checksum.
			off, line := batch.records.Record(i)
			if err := appendEvent(event, row.TS, uint64(i), off, line); err != nil {
				return nil, 0, err
			}
		}
		return postings, rowBytes, nil
	}

	add := func(row store.Row, off int, line []byte) error {
		if ordinal >= count {
			return errors.New("event index frame ordinal mismatch")
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		event, ok := projections.Project(projector, row.Line)
		i := ordinal
		ordinal++
		if ok {
			return appendEvent(event, row.TS, i, off, line)
		}
		return nil
	}
	switch {
	case batch == nil:
		if err := store.VisitDecodedRecords(payload, add); err != nil {
			return postings, 0, err
		}
	default:
		for remaining := payload; len(remaining) > 0; {
			off := len(payload) - len(remaining)
			var line []byte
			line, remaining, _ = bytes.Cut(remaining, []byte{'\n'})
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			// The legacy appender checked exact row/payload parity.
			if ordinal >= uint64(len(batch.rows)) {
				return postings, 0, errors.New("event index frame ordinal mismatch")
			}
			if err := add(batch.rows[ordinal], off, line); err != nil {
				return postings, 0, err
			}
		}
	}
	if ordinal != count {
		return postings, 0, errors.New("event index frame ordinal mismatch")
	}
	return postings, rowBytes, nil
}

func (w *eventTailWriter) write(f *Frame, postings []ingest.Posting) error {
	if len(postings) == 0 {
		return nil
	}
	offset := &eventTailOffset{file: w.tail.file, next: w.next}
	w.dirty = true
	if err := writeFrameEventPostings(offset, f, postings); err != nil {
		cause := fmt.Errorf("write WAL event postings: %w", err)
		pathErr, _ := err.(*os.PathError)
		if err == syscall.ENOSPC || pathErr != nil && pathErr.Err == syscall.ENOSPC {
			return eventSpoolNoSpace{cause}
		}
		return cause
	}
	f.eventBase, f.eventCount = w.next, len(postings)
	w.next = offset.next
	return nil
}

type eventTailOffset struct {
	file io.WriterAt
	next int64
}

func (w *eventTailOffset) Write(b []byte) (int, error) {
	n, err := w.file.WriteAt(b, w.next)
	w.next += int64(n)
	return n, err
}

func (c *Capture) EventScanStats() (frames, rowBytes int) {
	return c.lease.bounds.eventFrames, c.lease.bounds.eventRowBytes
}

// EventRuns exposes only posting ranges belonging to this committed capture.
// Callers keep c live until all runs have been consumed.
func (c *Capture) EventRuns(start, end time.Time, work *store.QueryWork, visit func(ingest.EventRun) error) error {
	return c.EventCandidateRuns(context.Background(), start, end, 0, work, visit)
}

// EventCandidateRuns selects overlapping committed frames and skips posting
// I/O when the pinned frame's address summary rules out the key.
func (c *Capture) EventCandidateRuns(ctx context.Context, start, end time.Time, key uint64, work *store.QueryWork, visit func(ingest.EventRun) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tail := c.lease.events
	if tail == nil || c.lease.bounds.eventFrames == 0 {
		return work.Charge()
	}
	probe := eventIPProbe(key)
	return c.visitLiteralFrames(start, end, work, func(frame *Frame) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		if frame.eventCount == 0 || frame.MaxTime.Before(start) || !frame.MinTime.Before(end) {
			return nil
		}
		if key&ingest.SourceIPKeyBit != 0 {
			if err := work.Charge(3); err != nil {
				return err
			}
			if !frame.eventIPs.contains(probe) {
				return nil
			}
		}
		run := ingest.EventRun{Count: frame.eventCount,
			ReadPosting: func(i int) (ingest.Posting, error) {
				return readFrameEventPosting(tail.file, frame, i)
			},
			Load: func(p ingest.Posting, work *store.QueryWork) (store.Row, error) {
				return c.readEventRow(frame, p, work)
			}}
		return visit(run)
	})
}

func (c *Capture) readEventRow(f *Frame, p ingest.Posting, work *store.QueryWork) (row store.Row, err error) {
	available := f.End - f.Start - frameHeader
	if p.Aux == 0 || int64(p.Offset)+int64(p.Aux) > available ||
		p.Ordinal < f.FirstOrdinal || p.Ordinal >= f.NextOrdinal {
		return row, errors.New("WAL event locator outside frame")
	}
	start := f.Start + frameHeader + int64(p.Offset)
	if err := work.Charge(1, uint64(p.Aux)); err != nil {
		return row, err
	}
	data := make([]byte, p.Aux)
	if n, err := c.ReadAt(data, start); err != nil {
		return row, err
	} else if n != len(data) {
		return row, io.ErrUnexpectedEOF
	}
	if crc32.Checksum(data, table) != p.Check {
		return row, errors.New("WAL event row checksum mismatch")
	}
	err = store.VisitDecoded(data, func(decoded store.Row) error {
		row = decoded
		return nil
	})
	if err == nil && !row.TS.Equal(p.Time()) {
		err = errors.New("WAL event row timestamp changed")
	}
	return row, err
}

// EventScanStats observes the current frame and row bounds without pinning.
func (l *Log) EventScanStats() (frames, rowBytes int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bounds.eventFrames, l.bounds.eventRowBytes
}
