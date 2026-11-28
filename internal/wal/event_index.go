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
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// Event postings are private derived data, one spool per WAL inode. The
// capture file owns the spool until all references to that inode drain.
type eventTail struct {
	file *os.File
	end  int64 // first unused byte, under the WAL I/O mutex
}

func (l *Log) openEventTail() (*eventTail, error) {
	var nonce [stageIDSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	name := walStagePrefix + hex.EncodeToString(nonce[:])
	f, err := openRegular(l.dir, name, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if err != nil {
		return nil, err
	}
	// A process exit releases the spool. Normal WAL staging recovery also
	// recognizes the name if the process dies before unlink.
	if err := errors.Join(f.Chmod(0600), l.removeStage(name)); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &eventTail{file: f}, nil
}

func (t *eventTail) close() error {
	if t == nil {
		return nil
	}
	return t.file.Close()
}

// EnableEventSearch rebuilds the derived index before the runtime begins
// serving. The owner has already validated and selected a bounded suffix.
func (l *Log) EnableEventSearch(ctx context.Context) (err error) {
	l.ioMu.Lock()
	defer l.ioMu.Unlock()
	if l.captures != nil && l.captures.events != nil {
		return errors.New("WAL event index already enabled")
	}
	c, err := l.Capture(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Release()) }()
	tail, err := l.openEventTail()
	if err != nil {
		return err
	}
	installed := false
	defer func() {
		if !installed {
			err = errors.Join(err, tail.close())
		}
	}()

	frames := append([]Frame(nil), c.lease.frames...)
	writer := eventTailWriter{tail: tail}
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
	l.frames, l.captures.events = frames, tail
	l.bounds.eventFrames, l.bounds.eventRowBytes = eventFrames, eventRowBytes
	tail.end = writer.next
	l.mu.Unlock()
	installed = true
	return nil
}

// A writer reuses its scratch across frames. Neither a failed append nor a
// failed tail replacement can publish its prepared posting ranges.
type eventTailWriter struct {
	tail  *eventTail
	next  int64
	rows  []ingest.Posting
	dirty bool
}

func (w *eventTailWriter) index(f *Frame, payload []byte, rows []store.Row) error {
	w.rows = w.rows[:0]
	ordinal := f.FirstOrdinal
	for remaining := payload; len(remaining) > 0; {
		off := len(payload) - len(remaining)
		var line []byte
		line, remaining, _ = bytes.Cut(remaining, []byte{'\n'})
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		add := func(row store.Row) error {
			if event, ok := ingest.MapEvent(row.Line); ok {
				f.eventRowBytes = max(f.eventRowBytes, len(line))
				w.rows = ingest.AppendPostings(w.rows, event, row.TS, ordinal,
					uint32(off), uint32(len(line)), crc32.Checksum(line, table))
			}
			return nil
		}
		if rows == nil {
			if err := store.VisitDecoded(line, add); err != nil {
				return err
			}
		} else {
			// Append already checked exact row/payload parity.
			if err := add(rows[ordinal-f.FirstOrdinal]); err != nil {
				return err
			}
		}
		ordinal++
	}
	if ordinal != f.NextOrdinal {
		return errors.New("event index frame ordinal mismatch")
	}
	if len(w.rows) == 0 {
		return nil
	}
	ingest.SortPostings(w.rows)
	offset := &eventTailOffset{file: w.tail.file, next: w.next}
	w.dirty = true
	if err := ingest.WritePostings(offset, w.rows); err != nil {
		return fmt.Errorf("write WAL event postings: %w", err)
	}
	f.eventBase, f.eventCount = w.next, len(w.rows)
	w.next = offset.next
	return nil
}

type eventTailOffset struct {
	file *os.File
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
	tail := c.lease.events
	if tail == nil || c.lease.bounds.eventFrames == 0 {
		return work.Charge()
	}
	frames, err := c.framesInRange(start, end, work)
	if err != nil {
		return err
	}
	for _, frame := range frames {
		if err := work.Charge(1); err != nil {
			return err
		}
		if frame.eventCount == 0 || frame.MaxTime.Before(start) || !frame.MinTime.Before(end) {
			continue
		}
		run := ingest.EventRun{Reader: tail.file, Base: frame.eventBase, Count: frame.eventCount,
			Load: func(p ingest.Posting, work *store.QueryWork) (store.Row, error) {
				return c.readEventRow(frame, p, work)
			}}
		if err := visit(run); err != nil {
			return err
		}
	}
	return nil
}

func (c *Capture) readEventRow(f Frame, p ingest.Posting, work *store.QueryWork) (row store.Row, err error) {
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
