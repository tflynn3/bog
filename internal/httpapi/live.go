package httpapi

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"io"
	"net/http"
	"strconv"
	"time"

	"bog/internal/store"
)

// LiveSubscription provides committed rows in publication order. NextBatch
// waits for the first row, fills at most len(dst) rows without waiting for
// more, and unblocks on cancellation. Rows are borrowed until the next call.
// The handler owns Close after admission.
type LiveSubscription interface {
	NextBatch(context.Context, []store.Row) (int, error)
	Close()
}

const (
	liveBatchRows     = 1024
	liveBufferBytes   = 128 << 10
	liveFlushInterval = 10 * time.Millisecond
	// A quoted JSON string can expand to six bytes per input byte. The
	// envelope includes an RFC3339 timestamp with nanoseconds and offset.
	liveRecordOverhead = len(`data: {"ts":"","line":""}`) + len(time.RFC3339Nano) + 2
	// Leave time for HTTP and storage to drain after a stalled write.
	liveWriteTimeout = time.Second
)

// NewLiveHandler streams newly published rows as SSE messages. It flushes a
// ready marker after subscribing. Cancel lifetime before HTTP drain.
func NewLiveHandler(lifetime context.Context, subscribe func() (LiveSubscription, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(lifetime, cancel)
		defer stop()
		if lifetime.Err() != nil {
			http.Error(w, "live tail unavailable", http.StatusServiceUnavailable)
			return
		}
		if ctx.Err() != nil {
			return
		}

		stream := http.NewResponseController(w)
		if err := stream.SetWriteDeadline(time.Now().Add(liveWriteTimeout)); err != nil {
			http.Error(w, "streaming unavailable", http.StatusInternalServerError)
			return
		}
		sub, err := subscribe()
		if err != nil {
			http.Error(w, "live tail unavailable", http.StatusServiceUnavailable)
			return
		}
		defer sub.Close()

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		// Standalone clients can use EventSource open. Only committed rows
		// carry data fields on this stream.
		ready := "event: ready\n\n"
		if projectCursorScopeFor(r.Context()).project != "" {
			// Project tail clients expect a JSON ready payload.
			ready = "event: ready\ndata: {}\n\n"
		}
		writeLiveString(w, ready)
		flushLive(stream)
		clearLiveWriteDeadline(stream)

		output := bufio.NewWriterSize(w, liveBufferBytes)
		var record []byte
		var rows [liveBatchRows]store.Row
		var encoder liveRowEncoder
		for {
			n, err := sub.NextBatch(ctx, rows[:])
			now := time.Now()
			setLiveWriteDeadline(stream, now.Add(liveWriteTimeout))
			if err != nil {
				// net/http still writes the end of the response on return.
				return
			}
			nextFlush := now.Add(liveFlushInterval)
			for i, row := range rows[:n] {
				if ctx.Err() != nil {
					break
				}
				// Encode directly into spare output buffer capacity when
				// even the worst-case escaping fits. Large or boundary
				// records use one reusable scratch slice.
				dst := record[:0]
				direct := len(row.Line) <= (output.Available()-liveRecordOverhead)/6 &&
					output.Available() >= liveRecordOverhead
				if direct {
					dst = output.AvailableBuffer()
				}
				wire, err := encoder.appendRow(dst, row)
				if err != nil {
					panic(http.ErrAbortHandler)
				}
				if n, err := output.Write(wire); err != nil || n != len(wire) {
					panic(http.ErrAbortHandler)
				}
				if !direct && cap(wire) <= liveBufferBytes {
					record = wire
				}
				if i%64 == 63 && time.Now().After(nextFlush) {
					flushLiveBatch(output, stream)
					nextFlush = time.Now().Add(liveFlushInterval)
				}
			}
			// Flush the final bytes even when the source is now idle.
			flushLiveBatch(output, stream)
			clear(rows[:n])
			if ctx.Err() != nil {
				return
			}
			clearLiveWriteDeadline(stream)
		}
	})
}

// Successive rows often share a UTC second. Cache its formatted date and
// time for this stream while preserving nanoseconds and the exact wire form.
type liveRowEncoder struct {
	stamp  [len("2006-01-02T15:04:05Z")]byte
	second int64
	cached bool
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
	original, start := text, len(dst)
	dst = append(dst, '"')
	for len(text) != 0 {
		n := livePlainPrefix(text)
		dst = append(dst, text[:n]...)
		text = text[n:]
		if len(text) == 0 {
			break
		}
		if c := text[0]; c == '"' || c == '\\' {
			dst = append(dst, '\\', c)
			text = text[1:]
		} else {
			return jsontext.AppendQuote(dst[:start], original)
		}
	}
	return append(dst, '"'), nil
}

// Check ordinary ASCII eight bytes at a time. Control bytes and Unicode
// go through the same JSON encoder used for every other SSE record.
func livePlainPrefix(s string) int {
	const ones = 0x0101010101010101
	const high = 0x8080808080808080
	hasZero := func(word uint64) bool { return (word-ones)&^word&high != 0 }
	i := 0
	for ; i+8 <= len(s); i += 8 {
		word := binary.LittleEndian.Uint64([]byte(s[i : i+8]))
		if word&high != 0 || hasZero(word&0xe0e0e0e0e0e0e0e0) ||
			hasZero(word^('"'*ones)) || hasZero(word^('\\'*ones)) {
			break
		}
	}
	for ; i < len(s); i++ {
		if c := s[i]; c < ' ' || c >= 0x80 || c == '"' || c == '\\' {
			break
		}
	}
	return i
}

func setLiveWriteDeadline(stream *http.ResponseController, deadline time.Time) {
	if err := stream.SetWriteDeadline(deadline); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func writeLiveString(w io.Writer, text string) {
	if n, err := io.WriteString(w, text); err != nil || n != len(text) {
		panic(http.ErrAbortHandler)
	}
}

func flushLiveBatch(output *bufio.Writer, stream *http.ResponseController) {
	if err := output.Flush(); err != nil {
		panic(http.ErrAbortHandler)
	}
	flushLive(stream)
}

func flushLive(stream *http.ResponseController) {
	if err := stream.Flush(); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func clearLiveWriteDeadline(stream *http.ResponseController) {
	// An idle stream may outlive the server's ordinary WriteTimeout.
	setLiveWriteDeadline(stream, time.Time{})
}
