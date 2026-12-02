package wal

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"time"

	"bog/internal/store"
)

const frameHeader = 16
const MaxLiveFrames = 32768

// Frame describes one whole committed append and its verified time bounds.
type Frame struct {
	Start, End                int64
	FirstOrdinal, NextOrdinal uint64
	MinTime, MaxTime          time.Time
	MaxLineBytes              int
	Ordered                   bool
	shortEventTimes           bool
	// Bind cached metadata to the exact header and payload bytes.
	digest        [sha256.Size]byte
	eventBase     int64
	eventCount    int
	eventRowBytes int
	eventIPs      eventIPSummary
	search        *frameSearchSummary
	requests      *requestFrameIndex
}

func (f *Frame) add(row store.Row, last *time.Time) error {
	ts := row.TS.UTC()
	if f.NextOrdinal == ^uint64(0) {
		return errors.New("WAL ordinal overflow")
	}
	switch {
	case f.FirstOrdinal == f.NextOrdinal:
		f.MinTime, f.MaxTime, f.Ordered = ts, ts, true
	case f.Ordered && !ts.Before(*last):
		f.MaxTime = ts
	default:
		if ts.Before(f.MinTime) {
			f.MinTime = ts
		}
		if ts.After(f.MaxTime) {
			f.MaxTime = ts
		}
		f.Ordered = false
	}
	*last = ts
	f.MaxLineBytes = max(f.MaxLineBytes, len(row.Line))
	f.NextOrdinal++
	return nil
}

func readFrame(input io.Reader, pos, end int64, header *[frameHeader]byte, payload *[]byte) error {
	if end-pos < frameHeader {
		return fmt.Errorf("incomplete committed frame header at %d", pos)
	}
	if _, err := io.ReadFull(input, header[:]); err != nil {
		return fmt.Errorf("read committed frame header at %d: %w", pos, err)
	}
	n, err := framePayloadLength(header[:], pos, end)
	if err != nil {
		return err
	}
	if cap(*payload) < int(n) {
		*payload = make([]byte, n, min(store.MaxBatch, max(int(n), 2*cap(*payload))))
	}
	*payload = (*payload)[:n]
	if _, err := io.ReadFull(input, *payload); err != nil {
		return fmt.Errorf("read committed frame payload at %d: %w", pos, err)
	}
	if crc32.Checksum(*payload, table) != binary.LittleEndian.Uint32(header[8:]) {
		return fmt.Errorf("invalid WAL checksum at %d", pos)
	}
	return nil
}

func framePayloadLength(header []byte, pos, end int64) (int, error) {
	n := binary.LittleEndian.Uint32(header)
	if crc32.Checksum(header[:12], table) != binary.LittleEndian.Uint32(header[12:]) {
		return 0, fmt.Errorf("invalid WAL header checksum at %d", pos)
	}
	if n == 0 || n > store.MaxBatch || binary.LittleEndian.Uint32(header[4:]) != ^n {
		return 0, fmt.Errorf("invalid WAL header at %d", pos)
	}
	if int64(n) > end-pos-frameHeader {
		return 0, fmt.Errorf("incomplete committed frame payload at %d", pos)
	}
	return int(n), nil
}

func frameDigest(header *[frameHeader]byte, payload []byte) (sum [sha256.Size]byte) {
	h := sha256.New()
	h.Write(header[:])
	h.Write(payload)
	h.Sum(sum[:0])
	return sum
}

// Captures can read a known complete extent in one operation. Matching
// the digest also verifies the frame header checked at append or replay.
func (f *Frame) readVerified(input io.ReaderAt, data []byte) error {
	n, err := input.ReadAt(data, f.Start)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrUnexpectedEOF
	}
	if sha256.Sum256(data) != f.digest {
		return fmt.Errorf("WAL frame differs from committed frame at %d", f.Start)
	}
	return nil
}

func scanFrames(ctx context.Context, input io.ReaderAt, start, end int64, ordinal uint64,
	visit func([]byte) error, index func(Frame) error, events *eventTailWriter, search *frameSearch,
) error {
	return walkFramePayloads(ctx, input, start, end, func(i int, pos, end int64, header *[frameHeader]byte, payload []byte) error {
		frame := Frame{Start: pos, End: end, FirstOrdinal: ordinal, NextOrdinal: ordinal, digest: frameDigest(header, payload)}
		if i < MaxLiveFrames {
			frame.search = search.prepare()
		}
		// VisitDecoded supplies validated rows. Keep the summary private
		// until the complete frame passes validation.
		var last time.Time
		requests := newRequestFrameBuilder(payload)
		completeRequests := search != nil && i < MaxLiveFrames
		if err := store.VisitDecoded(payload, func(row store.Row) error {
			frame.search.addLine(row.Line)
			completeRequests = completeRequests && requests.add(int(frame.NextOrdinal-ordinal), row)
			return frame.add(row, &last)
		}); err != nil {
			return fmt.Errorf("invalid WAL payload at %d: %w", pos, err)
		}
		if visit != nil {
			if err := visit(payload); err != nil {
				return err
			}
		}
		if events != nil {
			if err := events.index(&frame, payload, nil); err != nil {
				return err
			}
		}
		if completeRequests {
			frame.requests = requests.publish()
			search.attachRequest(frame.requests)
		}
		ordinal = frame.NextOrdinal
		return index(frame)
	})
}

func walkFramePayloads(ctx context.Context, input io.ReaderAt, start, end int64, visit func(int, int64, int64, *[frameHeader]byte, []byte) error) error {
	r := bufio.NewReaderSize(io.NewSectionReader(input, start, end-start), 64<<10)
	var payload []byte
	var header [frameHeader]byte
	pos := start
	for i := 0; pos < end; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := readFrame(r, pos, end, &header, &payload); err != nil {
			return err
		}
		next := pos + frameHeader + int64(len(payload))
		if err := visit(i, pos, next, &header, payload); err != nil {
			return err
		}
		pos = next
	}
	return ctx.Err()
}

// ValidatePrefix checks a checkpoint boundary against the ordinary WAL. The
// first free ordinal must have been derived from whole checked frames.
func ValidatePrefix(input io.ReaderAt, end int64, ordinal uint64) error {
	next, err := WalkCommittedRows(context.Background(), input, int64(len(magic)), end, 0, nil)
	if err != nil {
		return err
	}
	if next != ordinal {
		return errors.New("checkpoint WAL prefix ordinal mismatch")
	}
	return nil
}

func (c *Capture) FrameCount() int { return len(c.lease.frames) }

// ScanBounds describes the largest frame payload and decoded line in the view.
func (c *Capture) ScanBounds() (frameBytes, lineBytes int) {
	return c.lease.bounds.frameBytes, c.lease.bounds.lineBytes
}

type frameBounds struct {
	frameBytes, lineBytes int
	unordered             bool
	eventFrames           int
	eventRowBytes         int
}

func (b *frameBounds) add(frame Frame, previous *Frame) {
	if frame.eventCount != 0 {
		b.eventFrames++
		b.eventRowBytes = max(b.eventRowBytes, frame.eventRowBytes)
	}
	b.frameBytes = max(b.frameBytes, int(frame.End-frame.Start)-frameHeader)
	b.lineBytes = max(b.lineBytes, frame.MaxLineBytes)
	b.unordered = b.unordered || !frame.Ordered || previous != nil && frame.MinTime.Before(previous.MaxTime)
}

func (c *Capture) SeekWork() uint64 {
	if c.lease.bounds.unordered {
		return 0
	}
	return uint64(2 * bits.Len(uint(len(c.lease.frames))))
}
