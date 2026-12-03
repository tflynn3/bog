package wal

import (
	"context"
	"errors"
	"io"
	"runtime/trace"

	"bog/internal/store"
)

// LiveReplayScratch retains at most one verified frame and a physical restart
// offset. It owns the copied bytes, and keeps no capture or file reference.
type LiveReplayScratch struct {
	data        []byte
	fingerprint frameFingerprint
	first, end  uint64
	next        uint64
	offset      int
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
	var readBytes, decodedBytes, emitted uint64
	defer func() {
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.replay-wal-bytes", "from=%d through=%d read=%d decoded=%d emitted=%d", from, through, readBytes, decodedBytes, emitted)
		}
	}()
	return c.withCaptureFile(func(input io.ReaderAt) error {
		next := from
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
				size := f.End - f.Start
				if size <= frameHeader || size > store.MaxBatch+frameHeader {
					return errors.New("invalid WAL live replay frame extent")
				}
				if cap(s.data) < int(size) {
					s.data = make([]byte, size, min(store.MaxBatch+frameHeader, max(int(size), 2*cap(s.data))))
				}
				s.data = s.data[:size]
				if err := f.readVerified(input, s.data); err != nil {
					return err
				}
				readBytes += uint64(size)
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
			offset := s.offset
			err := store.VisitDecodedRecords(s.data[offset:], func(row store.Row, at int, raw []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				decodedBytes += uint64(len(raw))
				accepted, err := visit(next, row)
				if err != nil {
					return err
				}
				if !accepted {
					return errStopOrdinalScan
				}
				next++
				emitted++
				s.next, s.offset = next, min(len(s.data), offset+at+len(raw)+1)
				if next == min(through, f.NextOrdinal) {
					return errStopOrdinalScan
				}
				return nil
			})
			if err != nil && err != errStopOrdinalScan {
				return err
			}
			if next == through || err == errStopOrdinalScan && next < f.NextOrdinal {
				return ctx.Err()
			}
			if next != f.NextOrdinal {
				break
			}
		}
		if next != through {
			return errors.New("WAL live replay is missing committed ordinals")
		}
		return ctx.Err()
	})
}
