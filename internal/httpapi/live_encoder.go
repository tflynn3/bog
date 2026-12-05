package httpapi

import (
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"math/bits"
	"runtime/trace"
	"strconv"
	"time"

	"bog/internal/store"
)

const (
	// A typical full drain fits into one buffer even with SSE framing.
	liveBufferBytes = 512 << 10
	// A quoted JSON string can expand to six bytes per input byte. The
	// envelope includes an RFC3339 timestamp with nanoseconds and offset.
	liveRecordOverhead = len(`data: {"ts":"","line":""}`) + len(time.RFC3339Nano) + 2
)

// Successive rows often share a UTC second. Cache its formatted date and
// time for this stream while preserving nanoseconds and the exact wire form.
type liveRowEncoder struct {
	stamp  [len("2006-01-02T15:04:05Z")]byte
	second int64
	cached bool
}

// Encode a bounded group of complete frames before writing to the socket.
// A large first row can grow past the buffer and is written on its own.
func (e *liveRowEncoder) appendBatch(ctx context.Context, dst []byte, rows []store.Row, records [][]byte) ([]byte, int, error) {
	defer trace.StartRegion(ctx, "tail.encode").End()
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		var record []byte
		if records != nil {
			record = records[i]
		}
		wire, accepted, err := e.appendFrame(dst, row, record)
		if err != nil {
			return nil, 0, err
		}
		if !accepted {
			return dst, i, nil
		}
		dst = wire
	}
	return dst, len(rows), nil
}

func (e *liveRowEncoder) appendFrame(dst []byte, row store.Row, record []byte) ([]byte, bool, error) {
	remaining := min(liveBufferBytes, cap(dst)) - len(dst)
	if len(record) != 0 {
		if len(dst) != 0 && len(record)+len("data: \n\n") > remaining {
			return dst, false, nil
		}
		dst = append(dst, "data: "...)
		dst = append(dst, record...)
		return append(dst, '\n', '\n'), true, nil
	}
	if len(dst) != 0 && (remaining < liveRecordOverhead || len(row.Line) > (remaining-liveRecordOverhead)/6) {
		return dst, false, nil
	}
	wire, err := e.appendRow(dst, row)
	return wire, err == nil, err
}

func (e *liveRowEncoder) appendRow(dst []byte, row store.Row) ([]byte, error) {
	dst = append(dst, `data: {"ts":"`...)
	dst, err := e.appendTime(dst, row.TS)
	if err != nil {
		return nil, err
	}
	dst = append(dst, `","line":`...)
	dst, err = appendLiveText(dst, row.Line)
	if err != nil {
		return nil, err
	}
	return append(dst, "}\n\n"...), nil
}

func (e *liveRowEncoder) appendTime(dst []byte, ts time.Time) ([]byte, error) {
	if ts.Location() != time.UTC {
		return ts.AppendText(dst)
	}
	second := ts.Unix()
	if !e.cached || e.second != second {
		e.cached = false
		if _, err := ts.Truncate(time.Second).AppendText(e.stamp[:0]); err != nil {
			return nil, err
		}
		e.second, e.cached = second, true
	}
	nanos := ts.Nanosecond()
	if nanos == 0 {
		return append(dst, e.stamp[:]...), nil
	}
	dst = append(dst, e.stamp[:len(e.stamp)-1]...)
	point := len(dst)
	// Leading 1 preserves all nine fractional digits, including zeros.
	dst = strconv.AppendInt(dst, int64(nanos)+1e9, 10)
	dst[point] = '.'
	for dst[len(dst)-1] == '0' {
		dst = dst[:len(dst)-1]
	}
	return append(dst, 'Z'), nil
}

func appendLiveText(dst []byte, text string) ([]byte, error) {
	start := len(dst)
	dst = append(dst, '"')
	for rest := text; ; {
		n := livePlainPrefix(rest)
		if n == len(rest) {
			dst = append(dst, rest...)
			return append(dst, '"'), nil
		}
		if c := rest[n]; c == '"' || c == '\\' {
			dst = append(dst, rest[:n]...)
			dst = append(dst, '\\', c)
			rest = rest[n+1:]
		} else {
			return jsontext.AppendQuote(dst[:start], text)
		}
	}
}

// Check ordinary ASCII eight bytes at a time. Control bytes and Unicode
// go through the same JSON encoder used for every other SSE record.
func livePlainPrefix(s string) int {
	const ones = 0x0101010101010101
	const high = 0x8080808080808080
	zeroBytes := func(word uint64) uint64 { return (word - ones) &^ word & high }
	i := 0
	for ; i+8 <= len(s); i += 8 {
		word := binary.LittleEndian.Uint64([]byte(s[i : i+8]))
		special := word&high | zeroBytes(word&0xe0e0e0e0e0e0e0e0) |
			zeroBytes(word^('"'*ones)) | zeroBytes(word^('\\'*ones))
		if special != 0 {
			// Subtraction can mark bytes above a match through borrows.
			// The least significant marked byte is always exact.
			return i + bits.TrailingZeros64(special)/8
		}
	}
	for ; i < len(s); i++ {
		if c := s[i]; c < ' ' || c >= 0x80 || c == '"' || c == '\\' {
			break
		}
	}
	return i
}
