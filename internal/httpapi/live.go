package httpapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/trace"
	"strconv"
	"sync"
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

// A subscription may lend complete JSON objects from verified storage until
// the next call. For each nonempty record, the corresponding row is unused.
type liveJSONSubscription interface {
	NextBatchWithJSON(context.Context, []store.Row, [][]byte) (int, error)
}

const (
	liveBatchRows = 4096
	// A typical full drain fits into one buffer even with SSE framing.
	liveBufferBytes = 512 << 10
	// Renew the socket deadline after each flushed piece of a delivery.
	// One prepared delivery can take several writes on a small TCP window.
	liveWriteBytes     = 64 << 10
	liveFastWriteBytes = 128 << 10
	// Limit how many bytes must fit in a backed-up socket before delivery
	// can acknowledge progress and renew its deadline.
	liveSlowWriteBytes = 8 << 10
	liveSlowWrite      = 25 * time.Millisecond
	liveFastWrites     = 8
	// A quoted JSON string can expand to six bytes per input byte. The
	// envelope includes an RFC3339 timestamp with nanoseconds and offset.
	liveRecordOverhead = len(`data: {"ts":"","line":""}`) + len(time.RFC3339Nano) + 2
	liveWriteTimeout   = 2 * time.Second
	// Retained replay can catch up after a longer transient reader stall.
	// Shutdown interrupts a blocked write independently of this budget.
	liveReplayWriteTimeout = 4 * time.Second
)

// NewLiveHandler streams newly published rows as SSE messages. It flushes a
// ready marker after subscribing. Cancel lifetime before HTTP drain.
func NewLiveHandler(lifetime context.Context, subscribe func() (LiveSubscription, error)) http.Handler {
	return newLiveHandler(lifetime, subscribe, liveWriteTimeout)
}

// NewReplayLiveHandler allows extra time for a stalled client to resume a
// subscription that can recover missed queue entries from retained storage.
func NewReplayLiveHandler(lifetime context.Context, subscribe func() (LiveSubscription, error)) http.Handler {
	return newLiveHandler(lifetime, subscribe, liveReplayWriteTimeout)
}

func newLiveHandler(lifetime context.Context, subscribe func() (LiveSubscription, error), writeTimeout time.Duration) http.Handler {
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
		transport := liveTransport{stream: http.NewResponseController(w), chunkBytes: liveWriteBytes, timeout: writeTimeout}
		interrupted := make(chan struct{})
		stop := context.AfterFunc(lifetime, func() {
			defer close(interrupted)
			cancel()
			transport.interrupt(ctx)
		})
		defer func() {
			if !stop() {
				<-interrupted
			}
		}()
		if lifetime.Err() != nil {
			http.Error(w, "live tail unavailable", http.StatusServiceUnavailable)
			return
		}
		if ctx.Err() != nil {
			return
		}

		if err := transport.beginWrite(ctx, time.Now()); err != nil {
			if ctx.Err() == nil {
				http.Error(w, "streaming unavailable", http.StatusInternalServerError)
			}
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
		flushLive(transport.stream)
		if err := transport.endWrite(); err != nil {
			panic(http.ErrAbortHandler)
		}

		streamLiveRows(ctx, w, &transport, sub)
	})
}

type liveDelivery struct {
	wire, buffer []byte
	rows         int
	err          error
	stage        string
}

func streamLiveRows(ctx context.Context, w io.Writer, transport *liveTransport, sub LiveSubscription) {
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
	var flushedRows int
	stopStage := "eof"
	var stopErr error
	var flushedBytes, deliveryBytes int
	defer func() {
		if !trace.IsEnabled() {
			return
		}
		if stopErr == nil && ctx.Err() != nil {
			stopStage, stopErr = "canceled", ctx.Err()
		}
		trace.Logf(ctx, "tail.delivery-stop", "stage=%s flushed-rows=%d delivery-bytes=%d/%d error=%v",
			stopStage, flushedRows, flushedBytes, deliveryBytes, stopErr)
	}()
	for batch := range prepared {
		if ctx.Err() != nil {
			return
		}
		if batch.err != nil {
			stopStage, stopErr = batch.stage, batch.err
			panic(http.ErrAbortHandler)
		}
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.delivery-start", "flushed-rows=%d rows=%d wire=%d", flushedRows, batch.rows, len(batch.wire))
		}
		flushed, err := transport.writeBatch(ctx, w, batch.wire)
		if err != nil {
			if flushed == 0 && errors.Is(err, ctx.Err()) {
				return
			}
			if trace.IsEnabled() {
				flushedRows += bytes.Count(batch.wire[:flushed], []byte("\n\n"))
			}
			stopStage, stopErr = "transport", err
			flushedBytes, deliveryBytes = flushed, len(batch.wire)
			// Abort even on cancellation when a batch write has started.
			// A clean HTTP end would hide a partial SSE frame.
			panic(http.ErrAbortHandler)
		}
		flushedRows += batch.rows
		if trace.IsEnabled() {
			trace.Logf(ctx, "tail.delivery", "flushed-rows=%d rows=%d wire=%d", flushedRows, batch.rows, flushed)
		}
		available <- batch.buffer
	}
}

// One producer owns the subscription cursor and its scratch. It takes a
// buffer before reading storage, so a blocked socket can leave at most one
// other delivery staged. NextBatch releases all pins before encoding, and
// the writer returns a buffer only after its complete frames are flushed.
func prepareLiveRows(ctx context.Context, sub LiveSubscription, available <-chan []byte, prepared chan<- liveDelivery) {
	defer close(prepared)
	var rows [liveBatchRows]store.Row
	var records [][]byte
	var pending []store.Row
	var pendingJSON [][]byte
	var encoder liveRowEncoder
	var encodedRows int
	next := sub.NextBatch
	if source, ok := sub.(liveJSONSubscription); ok {
		records = make([][]byte, len(rows))
		next = func(ctx context.Context, dst []store.Row) (int, error) {
			return source.NextBatchWithJSON(ctx, dst, records[:len(dst)])
		}
	}
	for {
		var buffer []byte
		wait := trace.StartRegion(ctx, "tail.wait-buffer")
		select {
		case <-ctx.Done():
			wait.End()
			return
		case buffer = <-available:
		}
		wait.End()
		if len(pending) == 0 {
			n, err := next(ctx, rows[:])
			if err != nil {
				if ctx.Err() == nil && err != io.EOF {
					select {
					case <-ctx.Done():
					case prepared <- liveDelivery{err: err, stage: "read"}:
					}
				}
				return
			}
			pending = rows[:n]
			if records != nil {
				pendingJSON = records[:n]
			}
		}
		if buffer == nil {
			buffer = make([]byte, 0, liveBufferBytes)
		}
		wire, n, err := encoder.appendBatch(ctx, buffer, pending, pendingJSON)
		if err == nil && trace.IsEnabled() {
			encodedRows += n
			trace.Logf(ctx, "tail.encoded", "encoded-rows=%d rows=%d wire=%d", encodedRows, n, len(wire))
		}
		select {
		case <-ctx.Done():
			return
		case prepared <- liveDelivery{wire: wire, buffer: buffer, rows: n, err: err, stage: "encode"}:
		}
		if err != nil {
			return
		}
		clear(pending[:n])
		pending = pending[n:]
		if pendingJSON != nil {
			clear(pendingJSON[:n])
			pendingJSON = pendingJSON[n:]
		}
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
func (e *liveRowEncoder) appendBatch(ctx context.Context, dst []byte, rows []store.Row, records [][]byte) ([]byte, int, error) {
	defer trace.StartRegion(ctx, "tail.encode").End()
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		remaining := cap(dst) - len(dst)
		var wire []byte
		if records != nil && len(records[i]) != 0 {
			record := records[i]
			if i != 0 && len(record)+len("data: \n\n") > remaining {
				return dst, i, nil
			}
			wire = append(dst, "data: "...)
			wire = append(wire, record...)
			wire = append(wire, '\n', '\n')
		} else {
			if i != 0 && (remaining < liveRecordOverhead || len(row.Line) > (remaining-liveRecordOverhead)/6) {
				return dst, i, nil
			}
			var err error
			wire, err = e.appendRow(dst, row)
			if err != nil {
				return nil, 0, err
			}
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

func writeLiveString(w io.Writer, text string) {
	if n, err := io.WriteString(w, text); err != nil || n != len(text) {
		panic(http.ErrAbortHandler)
	}
}

type liveTransport struct {
	stream     *http.ResponseController
	timeout    time.Duration
	mu         sync.Mutex // Serializes deadline updates with process shutdown.
	writing    bool       // Protected by mu.
	chunkBytes int        // Owned by the handler.
	fast       int
}

func (t *liveTransport) beginWrite(ctx context.Context, started time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := t.stream.SetWriteDeadline(started.Add(t.timeout)); err != nil {
		return err
	}
	t.writing = true
	return nil
}

func (t *liveTransport) endWrite() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.writing = false
	// An idle stream may outlive the server's ordinary WriteTimeout.
	return t.stream.SetWriteDeadline(time.Time{})
}

func (t *liveTransport) interrupt(ctx context.Context) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.writing {
		return
	}
	// The HTTP server delegates deadline changes to the connection, which
	// can wake a blocked write. The handler still owns writes and flushes.
	if err := t.stream.SetWriteDeadline(time.Now()); err != nil && trace.IsEnabled() {
		trace.Logf(ctx, "tail.interrupt", "set write deadline: %v", err)
	}
}

// The timeout applies to flushed progress. Use smaller steps when a
// client falls behind so a narrow receive window can renew the deadline.
// The SSE message boundaries come from the encoded stream.
func (t *liveTransport) writeBatch(ctx context.Context, w io.Writer, wire []byte) (int, error) {
	flushed, rows := 0, 0
	tracing := trace.IsEnabled()
	for flushed < len(wire) {
		chunk := wire[flushed:min(len(wire), flushed+t.chunkBytes)]
		start := time.Now()
		if err := t.beginWrite(ctx, start); err != nil {
			return flushed, fmt.Errorf("set write deadline: %w", err)
		}
		write := trace.StartRegion(ctx, "tail.write")
		n, err := w.Write(chunk)
		write.End()
		if err != nil {
			return flushed, fmt.Errorf("write: %w", err)
		}
		if n != len(chunk) {
			return flushed, io.ErrShortWrite
		}
		flush := trace.StartRegion(ctx, "tail.flush")
		err = t.stream.Flush()
		flush.End()
		if err != nil {
			return flushed, fmt.Errorf("flush: %w", err)
		}
		if tracing {
			rows += bytes.Count(chunk, []byte("\n\n"))
			if flushed > 0 && wire[flushed-1] == '\n' && chunk[0] == '\n' {
				rows++
			}
			trace.Logf(ctx, "tail.flush-progress", "rows=%d wire=%d", rows, flushed+n)
		}
		flushed += n
		t.observeWrite(n, time.Since(start))
	}
	if err := t.endWrite(); err != nil {
		return flushed, fmt.Errorf("clear write deadline: %w", err)
	}
	return flushed, nil
}

func (t *liveTransport) observeWrite(n int, elapsed time.Duration) {
	switch {
	case elapsed >= liveSlowWrite:
		t.chunkBytes, t.fast = liveSlowWriteBytes, 0
	case t.chunkBytes < liveFastWriteBytes && n == t.chunkBytes:
		t.fast++
		if t.fast == liveFastWrites {
			t.chunkBytes, t.fast = min(liveFastWriteBytes, t.chunkBytes*8), 0
		}
	}
}

func flushLive(stream *http.ResponseController) {
	if err := stream.Flush(); err != nil {
		panic(http.ErrAbortHandler)
	}
}
