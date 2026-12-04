package wal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime/trace"

	"bog/internal/store"
)

const liveReplayReadBytes = 512 << 10

// LiveReplayScratch retains a bounded read buffer and a physical restart
// offset in its last verified frame. It keeps no capture or file reference.
type LiveReplayScratch struct {
	buffer      []byte
	data        []byte
	fingerprint frameFingerprint
	first, end  uint64
	next        uint64
	offset      int
}

// ScanCached visits the next ordinals in the scratch's verified frame alone.
// It holds no storage pin, so it can finish the frame after checkpoint
// selection. The caller uses the same scratch for a single replay cursor.
func (s *LiveReplayScratch) ScanCached(ctx context.Context, from, through uint64, visit func(uint64, store.Row) (bool, error)) error {
	if s.next != from || from >= min(s.end, through) {
		return ctx.Err()
	}
	before := s.next
	decoded, err := s.scanFrame(ctx, min(s.end, through), visit)
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-wal-cache", "from=%d through=%d decoded=%d emitted=%d", from, s.next, decoded, s.next-before)
	}
	return err
}

// Scan reads a half-open append range. A visitor returning false leaves its
// current ordinal unconsumed. The next scan can resume a partially consumed
// frame without reading, verifying, or skipping that frame's prefix again.
func (s *LiveReplayScratch) Scan(ctx context.Context, c *Capture, from, through uint64, visit func(uint64, store.Row) (bool, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if from >= through || through > c.NextOrdinal() {
		return errors.New("invalid WAL live replay range")
	}
	frames, err := c.watchFrameRange(from, through, nil)
	if err != nil {
		return err
	}
	var reads, readBytes, decodedBytes, emitted uint64
	defer func() {
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.replay-wal-bytes", "from=%d through=%d reads=%d read=%d decoded=%d emitted=%d", from, through, reads, readBytes, decodedBytes, emitted)
		}
	}()
	return c.withCaptureFile(func(input io.ReaderAt) error {
		next := from
		var unread []byte
		var readEnd int
		for i := range frames {
			if err := ctx.Err(); err != nil {
				return err
			}
			f := &frames[i]
			if next < f.FirstOrdinal || next >= f.NextOrdinal {
				break
			}
			if s.next != next || s.first != f.FirstOrdinal || s.end != f.NextOrdinal || s.fingerprint != f.fingerprint {
				s.end = 0
				if i >= readEnd {
					var err error
					unread, readEnd, err = s.readFrames(input, frames, i)
					if err != nil {
						return err
					}
					reads++
					readBytes += uint64(len(unread))
				}
				size := int(f.End - f.Start)
				s.data, unread = unread[:size], unread[size:]
				if !f.fingerprint.matches(s.data) {
					return fmt.Errorf("WAL frame differs from committed frame at %d", f.Start)
				}
				s.offset = frameHeader
				if skip := next - f.FirstOrdinal; skip != 0 {
					data := s.data[s.offset:]
					start, _, err := watchFrameRowBounds(ctx, data, skip, skip+1)
					if err != nil {
						return err
					}
					s.offset += start
				}
				s.next, s.first, s.end, s.fingerprint = next, f.FirstOrdinal, f.NextOrdinal, f.fingerprint
			}
			limit := min(through, f.NextOrdinal)
			decoded, err := s.scanFrame(ctx, limit, visit)
			if err != nil {
				return err
			}
			decodedBytes += decoded
			emitted += s.next - next
			next = s.next
			if next == through || next < limit {
				return ctx.Err()
			}
		}
		if next != through {
			return errors.New("WAL live replay is missing committed ordinals")
		}
		return ctx.Err()
	})
}

// Coalesce adjacent frames in the requested range into one read. Verify each
// frame before decoding it. A larger frame reads alone under the WAL batch cap.
func (s *LiveReplayScratch) readFrames(input io.ReaderAt, frames []Frame, first int) ([]byte, int, error) {
	start, end := frames[first].Start, frames[first].Start
	i := first
	for ; i < len(frames); i++ {
		f := &frames[i]
		if i > first && f.End-start > liveReplayReadBytes {
			break
		}
		if f.Start != end || f.End-f.Start <= frameHeader || f.End-f.Start > store.MaxBatch+frameHeader {
			return nil, 0, errors.New("invalid WAL live replay frame extent")
		}
		end = f.End
	}
	size := int(end - start)
	if cap(s.buffer) < size {
		s.buffer = make([]byte, size, max(size, liveReplayReadBytes))
	}
	data := s.buffer[:size]
	n, err := input.ReadAt(data, start)
	if err != nil {
		return nil, 0, err
	}
	if n != size {
		return nil, 0, io.ErrUnexpectedEOF
	}
	return data, i, nil
}

func (s *LiveReplayScratch) scanFrame(ctx context.Context, through uint64, visit func(uint64, store.Row) (bool, error)) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	offset := s.offset
	var decoded uint64
	err := store.VisitDecodedRecords(s.data[offset:], func(row store.Row, at int, raw []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		decoded += uint64(len(raw))
		accepted, err := visit(s.next, row)
		if err != nil {
			return err
		}
		if !accepted {
			return errStopOrdinalScan
		}
		s.next++
		s.offset = min(len(s.data), offset+at+len(raw)+1)
		if s.next == through {
			return errStopOrdinalScan
		}
		return nil
	})
	if err == errStopOrdinalScan {
		return decoded, ctx.Err()
	}
	if err == nil && s.next != through {
		err = errors.New("WAL live replay is missing committed ordinals")
	}
	return decoded, err
}
