package httpapi

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"runtime/trace"
	"strconv"
	"time"
	"unicode/utf16"
	"unicode/utf8"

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
	liveBatchRows = 4096
	// A typical full drain fits in one write and flush even with SSE framing.
	liveBufferBytes = 512 << 10
	// A quoted JSON string can expand to six bytes per input byte. The
	// envelope includes an RFC3339 timestamp with nanoseconds and offset.
	liveRecordOverhead = len(`data: {"ts":"","line":""}`) + len(time.RFC3339Nano) + 2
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
		if trace.IsEnabled() {
			var task *trace.Task
			ctx, task = trace.NewTask(ctx, "live tail")
			defer task.End()
		}
		stop := context.AfterFunc(lifetime, cancel)
		defer stop()
		if lifetime.Err() != nil {
			http.Error(w, "live tail unavailable", http.StatusServiceUnavailable)
			return
		}
		if ctx.Err() != nil {
			return
		}

		stream := newLiveResponse(w)
		if err := stream.controller.SetWriteDeadline(time.Now().Add(liveWriteTimeout)); err != nil {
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
		w.Header().Add("Vary", "Accept-Encoding")
		if acceptsLiveGzip(r.Header) {
			if err := stream.enableGzip(); err != nil {
				http.Error(w, "streaming unavailable", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Encoding", "gzip")
		}
		// Standalone clients can use EventSource open. Only committed rows
		// carry data fields on this stream.
		ready := "event: ready\n\n"
		if projectCursorScopeFor(r.Context()).project != "" {
			// Project tail clients expect a JSON ready payload.
			ready = "event: ready\ndata: {}\n\n"
		}
		if err := serveLiveRows(ctx, stream, sub, ready); err != nil {
			trace.Log(ctx, "tail.closed", err.Error())
			panic(http.ErrAbortHandler)
		}
	})
}

type liveDelivery struct {
	wire, buffer []byte
	rows         int
	err          error
}

func serveLiveRows(ctx context.Context, stream *liveResponse, sub LiveSubscription, ready string) error {
	if err := stream.deliver(ctx, []byte(ready)); err != nil {
		return err
	}
	if err := streamLiveRows(ctx, stream, sub); err != nil {
		return err
	}
	return stream.finish(ctx)
}

func streamLiveRows(ctx context.Context, stream *liveResponse, sub LiveSubscription) error {
	ctx, cancel := context.WithCancel(ctx)
	available := make(chan []byte, 2)
	available <- nil
	available <- nil
	prepared := make(chan liveDelivery, 1)
	go prepareLiveRows(ctx, sub, available, prepared)
	defer func() {
		cancel()
		// Join the producer before the handler closes the subscription.
		for range prepared {
		}
	}()
	var delivered uint64
	for batch := range prepared {
		if err := ctx.Err(); err != nil {
			trace.Log(ctx, "tail.closed", err.Error())
			return nil
		}
		if batch.err != nil {
			if batch.err == io.EOF {
				trace.Log(ctx, "tail.closed", batch.err.Error())
				return nil
			}
			return batch.err
		}
		if err := stream.deliver(ctx, batch.wire); err != nil {
			return err
		}
		delivered += uint64(batch.rows)
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.delivered", "rows=%d bytes=%d total=%d", batch.rows, len(batch.wire), delivered)
		}
		available <- batch.buffer
	}
	if err := ctx.Err(); err != nil {
		trace.Log(ctx, "tail.closed", err.Error())
	}
	return nil
}

// One producer owns the subscription cursor and its scratch. It takes a
// buffer before reading storage, so a blocked socket can leave at most one
// other delivery staged. NextBatch releases all pins before encoding, and
// the writer returns a buffer only after its complete frames are flushed.
func prepareLiveRows(ctx context.Context, sub LiveSubscription, available <-chan []byte, prepared chan<- liveDelivery) {
	defer close(prepared)
	var rows [liveBatchRows]store.Row
	var pending []store.Row
	var encoder liveRowEncoder
	for {
		var buffer []byte
		select {
		case <-ctx.Done():
			return
		case buffer = <-available:
		}
		if len(pending) == 0 {
			n, err := sub.NextBatch(ctx, rows[:])
			if err == nil && (n <= 0 || n > len(rows)) {
				err = errors.New("invalid live source delivery size")
			}
			if err != nil {
				select {
				case prepared <- liveDelivery{err: err}:
				case <-ctx.Done():
				}
				return
			}
			pending = rows[:n]
		}
		if buffer == nil {
			buffer = make([]byte, 0, liveBufferBytes)
		}
		wire, n, err := encoder.appendBatch(ctx, buffer, pending)
		select {
		case <-ctx.Done():
			return
		case prepared <- liveDelivery{wire: wire, buffer: buffer, rows: n, err: err}:
		}
		if err != nil {
			return
		}
		clear(pending[:n])
		pending = pending[n:]
	}
}

// Successive rows often share a UTC second. Cache its formatted date and
// time for this stream while preserving nanoseconds and the exact wire form.
type liveRowEncoder struct {
	stamp  [len("2006-01-02T15:04:05Z")]byte
	second int64
	cached bool
}

// Encode a bounded group of complete frames before writing to the socket.
// A large first row can grow past the buffer and is written on its own.
func (e *liveRowEncoder) appendBatch(ctx context.Context, dst []byte, rows []store.Row) ([]byte, int, error) {
	defer trace.StartRegion(ctx, "tail.encode").End()
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		remaining := cap(dst) - len(dst)
		if i != 0 && (remaining < liveRecordOverhead || len(row.Line) > (remaining-liveRecordOverhead)/6) {
			return dst, i, nil
		}
		wire, err := e.appendRow(dst, row)
		if err != nil {
			return nil, 0, err
		}
		if cap(wire) > liveBufferBytes {
			return wire, i + 1, nil
		}
		dst = wire
	}
	return dst, len(rows), nil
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
	dst = append(dst, '"')
	for len(text) != 0 {
		n := livePlainPrefix(text)
		dst = append(dst, text[:n]...)
		text = text[n:]
		if len(text) == 0 {
			break
		}
		r, width := utf8.DecodeRuneInString(text)
		switch r {
		case '"', '\\':
			dst = append(dst, '\\', byte(r))
		case '\b':
			dst = append(dst, `\b`...)
		case '\f':
			dst = append(dst, `\f`...)
		case '\n':
			dst = append(dst, `\n`...)
		case '\r':
			dst = append(dst, `\r`...)
		case '\t':
			dst = append(dst, `\t`...)
		default:
			if r == utf8.RuneError && width == 1 {
				return nil, errors.New("invalid UTF-8 in live row")
			}
			// Escape Unicode so a text-mode client can split SSE lines
			// without treating a character inside the JSON as a newline.
			if r <= 0xffff {
				dst = appendLiveCodeUnit(dst, r)
			} else {
				high, low := utf16.EncodeRune(r)
				dst = appendLiveCodeUnit(appendLiveCodeUnit(dst, high), low)
			}
		}
		text = text[width:]
	}
	return append(dst, '"'), nil
}

func appendLiveCodeUnit(dst []byte, r rune) []byte {
	const hex = "0123456789abcdef"
	return append(dst, '\\', 'u', hex[r>>12], hex[r>>8&15], hex[r>>4&15], hex[r&15])
}

// Check ordinary ASCII eight bytes at a time.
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
