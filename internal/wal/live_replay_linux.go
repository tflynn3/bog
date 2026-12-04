package wal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime/trace"
	"strings"

	"bog/internal/store"
)

const liveReplayDecodeBytes = 256 << 10

// LiveReplayScratch retains at most one verified frame and the undelivered
// rows from one decode window. It keeps no capture or file reference.
type LiveReplayScratch struct {
	data        []byte
	wire        string
	pending     []store.Row
	pendingAt   int
	fingerprint frameFingerprint
	first, end  uint64
	next        uint64
	offset      int
}

// LiveReplayRecord holds either a decoded row or its complete canonical JSON
// object. JSON has immutable backing and can outlive the capture and scratch.
type LiveReplayRecord struct {
	Row  store.Row
	JSON string
}

type liveReplayVisitor func(uint64, LiveReplayRecord) (bool, error)

// ScanCached visits the next ordinals in the scratch's verified frame alone.
// It holds no storage pin, so it can finish the frame after checkpoint
// selection. The caller uses the same scratch for a single replay cursor.
func (s *LiveReplayScratch) ScanCached(ctx context.Context, from, through uint64, visit func(uint64, store.Row) (bool, error)) error {
	return s.ScanCachedRecords(ctx, from, through, false, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		return visit(ordinal, record.Row)
	})
}

// ScanCachedRecords is ScanCached with optional canonical JSON output.
func (s *LiveReplayScratch) ScanCachedRecords(ctx context.Context, from, through uint64, compact bool, visit liveReplayVisitor) error {
	if s.next != from || from >= min(s.end, through) {
		return ctx.Err()
	}
	before := s.next
	decoded, wire, err := s.scanFrame(ctx, min(s.end, through), compact, visit)
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-wal-cache", "from=%d through=%d decoded=%d compact=%d emitted=%d", from, s.next, decoded, wire, s.next-before)
	}
	return err
}

// Scan reads a half-open append range. A visitor returning false leaves its
// current ordinal unconsumed. The next scan can resume a partially consumed
// frame without reading, verifying, or skipping that frame's prefix again.
func (s *LiveReplayScratch) Scan(ctx context.Context, c *Capture, from, through uint64, visit func(uint64, store.Row) (bool, error)) error {
	return s.ScanRecords(ctx, c, from, through, false, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		return visit(ordinal, record.Row)
	})
}

// ScanRecords is Scan with optional canonical JSON output. Keep compact
// consistent across calls on a scratch, including calls to ScanCachedRecords.
func (s *LiveReplayScratch) ScanRecords(ctx context.Context, c *Capture, from, through uint64, compact bool, visit liveReplayVisitor) error {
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
	var readBytes, decodedBytes, wireBytes, emitted uint64
	defer func() {
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.replay-wal-bytes", "from=%d through=%d read=%d decoded=%d compact=%d emitted=%d", from, through, readBytes, decodedBytes, wireBytes, emitted)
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
				s.wire = ""
				clear(s.pending)
				s.pending = s.pending[:0]
				s.pendingAt = 0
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
			limit := min(through, f.NextOrdinal)
			decoded, wire, err := s.scanFrame(ctx, limit, compact, visit)
			decodedBytes += decoded
			wireBytes += wire
			emitted += s.next - next
			if err != nil {
				return err
			}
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

func (s *LiveReplayScratch) scanFrame(ctx context.Context, through uint64, compact bool, visit liveReplayVisitor) (decoded, wire uint64, err error) {
	for s.next < through {
		if err := ctx.Err(); err != nil {
			return decoded, wire, err
		}
		if s.wire != "" {
			record, remaining, _ := strings.Cut(s.wire, "\n")
			accepted, err := visit(s.next, LiveReplayRecord{JSON: record})
			if err != nil || !accepted {
				return decoded, wire, err
			}
			s.next++
			s.wire = remaining
			continue
		}
		if s.pendingAt < len(s.pending) {
			accepted, err := visit(s.next, LiveReplayRecord{Row: s.pending[s.pendingAt]})
			if err != nil || !accepted {
				return decoded, wire, err
			}
			s.next++
			s.pending[s.pendingAt] = store.Row{}
			s.pendingAt++
			continue
		}
		s.pending, s.pendingAt = s.pending[:0], 0
		if s.offset == len(s.data) {
			return decoded, wire, errors.New("WAL live replay is missing committed ordinals")
		}

		// Decode each physical window once. Stopping VisitDecodedRecords at
		// every delivery would revalidate UTF-8 in the rest of the frame and
		// decode the first refused row again on the next call.
		data := liveReplayDecodeWindow(s.data[s.offset:])
		if compact && len(data) <= liveReplayDecodeBytes && liveCompactWire(data) {
			s.wire = string(data)
			wire += uint64(len(data))
			s.offset += len(data)
			continue
		}
		stopped := false
		err := store.VisitDecodedRecords(data, func(row store.Row, _ int, raw []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			decoded += uint64(len(raw))
			record := LiveReplayRecord{Row: row}
			if !stopped && s.next < through {
				accepted, err := visit(s.next, record)
				if err != nil {
					return err
				}
				if accepted {
					s.next++
					return nil
				}
				stopped = true
			}
			s.pending = append(s.pending, row)
			return nil
		})
		if err != nil {
			// A partial decode cannot resume from its previous byte offset.
			// A retry can seek to the ordinal again in a fresh capture.
			s.end = 0
			clear(s.pending)
			s.pending = s.pending[:0]
			return decoded, wire, err
		}
		s.offset += len(data)
		if stopped {
			break
		}
	}
	return decoded, wire, ctx.Err()
}

// The frame fingerprint binds these bytes to already validated WAL records.
// Check the subset we can copy as an SSE data field without interpreting
// JSON again. A historical WAL can contain unpaired surrogate escapes, and
// a CR would be parsed as a line boundary by an SSE reader. Both fall back
// to decoding and encoding the row. UTC and trimmed fractional seconds
// preserve the timestamp spelling used by the live encoder.
func liveCompactWire(data []byte) bool {
	const prefix = `{"ts":"`
	if len(data) == 0 || data[len(data)-1] != '\n' ||
		bytes.Contains(data, []byte(`\u`)) || bytes.IndexByte(data, '\r') >= 0 {
		return false
	}
	for len(data) != 0 {
		record, rest, _ := bytes.Cut(data, []byte{'\n'})
		fields, ok := bytes.CutPrefix(record, []byte(prefix))
		if !ok {
			return false
		}
		stamp, line, ok := bytes.Cut(fields, []byte(`","line":"`))
		if !ok || len(stamp) < 20 || len(stamp) > 30 || stamp[len(stamp)-1] != 'Z' ||
			len(stamp) > 20 && stamp[len(stamp)-2] == '0' || !bytes.HasSuffix(line, []byte(`"}`)) {
			return false
		}
		data = rest
	}
	return true
}

// A window ends at a physical line boundary. A single large line (or a
// legacy record without a final newline) may occupy a window by itself.
func liveReplayDecodeWindow(data []byte) []byte {
	if len(data) <= liveReplayDecodeBytes {
		return data
	}
	if end := bytes.LastIndexByte(data[:liveReplayDecodeBytes], '\n'); end >= 0 {
		return data[:end+1]
	}
	if end := bytes.IndexByte(data[liveReplayDecodeBytes:], '\n'); end >= 0 {
		return data[:liveReplayDecodeBytes+end+1]
	}
	return data
}
