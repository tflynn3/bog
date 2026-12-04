package httpapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"runtime/trace"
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

const liveBatchRows = 4096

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
