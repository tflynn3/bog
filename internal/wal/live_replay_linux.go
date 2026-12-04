package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime/trace"

	"bog/internal/store"
)

const (
	liveReplayDecodeBytes = 256 << 10
	// Read several SSE deliveries with one pin while bounding the detached
	// bytes independently of the maximum size of an individual WAL frame.
	liveReplayReadBytes  = 2 << 20
	liveReplayReadFrames = 16
	// Avoid pulling several deliveries into cache during a writer refill.
	liveReplayRefillBytes = 512 << 10
)

type liveReplayFrame struct {
	end     int
	through uint64
}

// LiveReplayScratch owns one verified read window and the undelivered rows
// from one decode window. It keeps no capture or file reference.
type LiveReplayScratch struct {
	window     []byte
	frames     [liveReplayReadFrames]liveReplayFrame
	frameCount int
	frame      int
	data       []byte
	rewrite    []byte
	record     []byte
	wireEnd    int
	wireClean  bool
	pending    []store.Row
	pendingAt  int
	end, next  uint64
	offset     int
}

// LiveReplayRecord holds either a decoded row or its complete JSON object.
// JSON borrows scratch space until the visitor returns. Copy it to the
// delivery buffer before keeping it, including when no capture is needed.
type LiveReplayRecord struct {
	Row  store.Row
	JSON []byte
}

type liveReplayVisitor func(uint64, LiveReplayRecord) (bool, error)

// Stage loads and verifies contiguous whole frames starting at from. A read
// may stop short of through at the byte or frame limit. The first frame can
// exceed the byte limit. Release the capture before visiting staged rows.
func (s *LiveReplayScratch) Stage(ctx context.Context, c *Capture, from, through uint64, refilling bool) error {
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
	if len(frames) == 0 || frames[0].FirstOrdinal > from {
		return errors.New("WAL live replay is missing committed ordinals")
	}

	s.frameCount = 0
	readBytes := liveReplayReadBytes
	if refilling {
		readBytes = liveReplayRefillBytes
	}
	start, end := frames[0].Start, frames[0].Start
	next := frames[0].FirstOrdinal
	count := 0
	for i := range frames[:min(len(frames), len(s.frames))] {
		f := &frames[i]
		if count != 0 && f.End-start > int64(readBytes) {
			break
		}
		size := f.End - f.Start
		if f.Start != end || f.FirstOrdinal != next || f.NextOrdinal <= next ||
			size <= frameHeader || size > store.MaxBatch+frameHeader {
			return errors.New("invalid WAL live replay frame extent")
		}
		end, next = f.End, f.NextOrdinal
		s.frames[count] = liveReplayFrame{end: int(end - start), through: next}
		count++
	}

	size := int(end - start)
	if cap(s.window) < size {
		capacity := max(size, min(readBytes, 2*cap(s.window)))
		if size > readBytes/2 && size < readBytes {
			capacity = readBytes
		}
		s.window = make([]byte, size, capacity)
	}
	s.window = s.window[:size]
	n, err := c.ReadAt(s.window, start)
	if err != nil {
		return err
	}
	if n != size {
		return io.ErrUnexpectedEOF
	}
	offset := 0
	for i := range frames[:count] {
		f := &frames[i]
		if err := ctx.Err(); err != nil {
			return err
		}
		end := s.frames[i].end
		if !f.fingerprint.matches(s.window[offset:end]) {
			return fmt.Errorf("WAL frame differs from committed frame at %d", f.Start)
		}
		offset = end
	}

	s.next = from
	s.openFrame(0)
	if skip := from - frames[0].FirstOrdinal; skip != 0 {
		start, _, err := watchFrameRowBounds(ctx, s.data[s.offset:], skip, skip+1)
		if err != nil {
			return err
		}
		s.offset += start
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.frameCount = count
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.replay-wal-staged", "from=%d through=%d read=%d frames=%d", from, next, size, count)
	}
	return nil
}

func (s *LiveReplayScratch) openFrame(i int) {
	start := 0
	if i != 0 {
		start = s.frames[i-1].end
	}
	f := s.frames[i]
	s.frame, s.end = i, f.through
	s.data = s.window[start:f.end]
	s.offset, s.wireEnd = frameHeader, 0
	s.record = nil
	clear(s.pending)
	s.pending, s.pendingAt = s.pending[:0], 0
}

// ScanCachedRecords visits successive ordinals in the verified window alone.
// The visitor can refuse a record to leave it for the next delivery. Keep
// compact consistent until all staged records have been consumed.
func (s *LiveReplayScratch) ScanCachedRecords(ctx context.Context, from, through uint64, compact bool, visit liveReplayVisitor) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.next != from || s.frameCount == 0 {
		return nil
	}
	var decodedBytes, wireBytes uint64
	for s.next < through {
		if s.next == s.end {
			if s.frame+1 == s.frameCount {
				break
			}
			s.openFrame(s.frame + 1)
		}
		limit := min(s.end, through)
		decoded, wire, err := s.scanFrame(ctx, limit, compact, visit)
		decodedBytes += decoded
		wireBytes += wire
		if err != nil {
			return err
		}
		if s.next < limit {
			break
		}
	}
	if trace.IsEnabled() && (s.next != from || decodedBytes != 0 || wireBytes != 0) {
		trace.Logf(ctx, "tail.replay-wal-cache", "from=%d through=%d decoded=%d compact=%d emitted=%d", from, s.next, decodedBytes, wireBytes, s.next-from)
	}
	return ctx.Err()
}

func (s *LiveReplayScratch) scanFrame(ctx context.Context, through uint64, compact bool, visit liveReplayVisitor) (decoded, wire uint64, err error) {
	for s.next < through {
		if err := ctx.Err(); err != nil {
			return decoded, wire, err
		}
		if len(s.record) != 0 {
			accepted, err := s.visitWire(s.record, visit)
			if err != nil || !accepted {
				return decoded, wire, err
			}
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
		rest := s.data[s.offset:]
		var data []byte
		if compact {
			if s.offset >= s.wireEnd {
				window := liveReplayDecodeWindow(rest)
				s.wireEnd = s.offset + len(window)
				s.wireClean = len(window) <= liveReplayDecodeBytes &&
					bytes.IndexByte(window, '\r') < 0 && !liveWireHasSurrogate(window)
			}
			data = s.data[s.offset:s.wireEnd]
			if len(data) <= liveReplayDecodeBytes {
				first, remaining, _ := bytes.Cut(data, []byte{'\n'})
				stamp, line, canonical := liveRecordFields(first, s.wireClean)
				if stamp != nil {
					if !canonical {
						s.rewrite = appendLiveRecord(s.rewrite[:0], stamp, line)
						first = s.rewrite
					}
					size := len(data) - len(remaining)
					wire += uint64(size)
					s.offset += size
					accepted, err := s.visitWire(first, visit)
					if err != nil || !accepted {
						return decoded, wire, err
					}
					continue
				}
				// Decode only the run of uncommon records. Keep the batch
				// decoder's shared string backing within that run.
				data = liveReplayDecodeRun(data, len(first), s.wireClean)
			}
		}
		if data == nil {
			data = liveReplayDecodeWindow(rest)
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
			s.frameCount = 0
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

func (s *LiveReplayScratch) visitWire(record []byte, visit liveReplayVisitor) (bool, error) {
	accepted, err := visit(s.next, LiveReplayRecord{JSON: record})
	if err != nil || !accepted {
		s.record = record
		return accepted, err
	}
	s.next++
	s.record = nil
	return true, nil
}

// liveRecordFields recognizes the common envelopes after the complete frame
// fingerprint has established that the record already passed WAL decoding.
// stamp excludes the zone and any redundant fractional digits. line includes
// the closing quote and brace, so normalization never touches the log text.
func liveRecordFields(record []byte, clean bool) (stamp, line []byte, canonical bool) {
	const prefix, separator = `{"ts":"`, `","line":"`
	const spacedPrefix, spacedSeparator = `{"ts": "`, `", "line": "`
	sep := separator
	fields, compact := bytes.CutPrefix(record, []byte(prefix))
	if !compact {
		var ok bool
		fields, ok = bytes.CutPrefix(record, []byte(spacedPrefix))
		if !ok {
			return nil, nil, false
		}
		sep = spacedSeparator
	}
	// An RFC3339 timestamp is at most 35 bytes. Seek its closing quote
	// without searching the original log text for the field separator.
	quote := bytes.IndexByte(fields[:min(len(fields), 36)], '"')
	if quote < 20 {
		return nil, nil, false
	}
	raw := fields[:quote]
	line, ok := bytes.CutPrefix(fields[quote:], []byte(sep))
	if !ok || bytes.IndexByte(raw, '\\') >= 0 ||
		!bytes.HasSuffix(line, []byte(`"}`)) || !clean && (bytes.IndexByte(line, '\r') >= 0 || liveWireHasSurrogate(line)) {
		return nil, nil, false
	}
	end := len(raw) - 1
	utc := raw[end] == 'Z'
	if !utc {
		if !bytes.HasSuffix(raw, []byte("+00:00")) && !bytes.HasSuffix(raw, []byte("-00:00")) {
			return nil, nil, false
		}
		end = len(raw) - len("+00:00")
	}
	for end > 20 && raw[end-1] == '0' {
		end--
	}
	if end == 20 {
		end = 19
	}
	return raw[:end], line, compact && utc && end == len(raw)-1
}

func appendLiveRecord(dst, stamp, line []byte) []byte {
	dst = append(dst, `{"ts":"`...)
	dst = append(dst, stamp...)
	dst = append(dst, `Z","line":"`...)
	return append(dst, line...)
}

// Find the end of consecutive records that need decoding. The first record
// has already failed the fast path, and data ends at a physical line boundary.
func liveReplayDecodeRun(data []byte, first int, clean bool) []byte {
	if first == len(data) {
		return data
	}
	for rest := data[first+1:]; len(rest) != 0; {
		record, next, _ := bytes.Cut(rest, []byte{'\n'})
		if stamp, _, _ := liveRecordFields(record, clean); stamp != nil {
			return data[:len(data)-len(rest)]
		}
		rest = next
	}
	return data
}

// Legacy WAL may contain lone surrogate escapes. Send those records through
// the decoder so the client sees the same replacement character as search.
// A possible surrogate is enough to select that path.
func liveWireHasSurrogate(data []byte) bool {
	for {
		_, rest, found := bytes.Cut(data, []byte(`\u`))
		if !found || len(rest) < 2 {
			return false
		}
		nibble := rest[1] | 0x20
		if rest[0]|0x20 == 'd' && ('8' <= nibble && nibble <= '9' || 'a' <= nibble && nibble <= 'f') {
			return true
		}
		data = rest
	}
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
