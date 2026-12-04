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

const liveBatchRows = 4096

const (
	// A fast socket can slow down during a write, before the transport can
	// react. Renew the deadline after at most this much ordinary replay.
	liveReplayBufferBytes = 32 << 10
	// Fill several socket writes during one storage visit when buffers are
	// available. This bounds the work before the first frame can be sent.
	liveReplayVisitBuffers = 4
)

// LiveBatchVisitor accepts a decoded row or a verified JSON object for that
// row. A nonempty object replaces the decoded row and is borrowed only
// until the call returns. Returning false leaves the row for the next
// delivery. Accept the first row even when it needs a larger buffer.
type LiveBatchVisitor func(row store.Row, record []byte) (bool, error)

// A replay subscription can build a delivery straight from verified storage.
// It must release its storage pins before returning to the socket writer.
type liveVisitingSubscription interface {
	VisitLiveBatch(context.Context, int, LiveBatchVisitor) (int, error)
}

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
	wire, buffer     []byte
	oversizedFlushed chan struct{}
	rows             int
	err              error
	stage            string
}

func streamLiveRows(ctx context.Context, w io.Writer, transport *liveTransport, sub LiveSubscription) {
	ctx, cancel := context.WithCancel(ctx)
	source, visits := sub.(liveVisitingSubscription)
	bufferBytes := liveBufferBytes
	if visits {
		bufferBytes = liveReplayBufferBytes
	}
	bufferCount := 2 * liveBufferBytes / bufferBytes
	available := make(chan []byte, bufferCount)
	for range bufferCount {
		available <- nil
	}
	prepared := make(chan liveDelivery, bufferCount-1)
	go prepareLiveRows(ctx, sub, source, bufferBytes, available, prepared)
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
		if batch.oversizedFlushed != nil {
			close(batch.oversizedFlushed)
		}
	}
}

// One producer owns the subscription cursor and its scratch. It takes a
// buffer before reading storage, so only a fixed number of deliveries can
// wait on a blocked socket. The subscription releases pins before delivery.
// The writer returns a buffer after its complete frames are flushed.
func prepareLiveRows(ctx context.Context, sub LiveSubscription, source liveVisitingSubscription, bufferBytes int, available <-chan []byte, prepared chan<- liveDelivery) {
	defer close(prepared)
	var pending []store.Row
	var encoder liveRowEncoder
	var encodedRows, visited, encodeSamples int
	var encodeTime time.Duration
	var stage string
	var tracing bool
	var rows []store.Row
	var deliveries [liveReplayVisitBuffers]liveDelivery
	var staged []liveDelivery
	var batch *liveDelivery
	var visit LiveBatchVisitor
	if source == nil {
		rows = make([]store.Row, liveBatchRows)
	} else {
		// Reuse the callback and its scratch for each synchronous visit.
		visit = func(row store.Row, record []byte) (bool, error) {
			if len(batch.wire) > bufferBytes {
				return false, nil
			}
			var encodeStart time.Time
			if tracing {
				if visited%64 == 0 {
					encodeStart = time.Now()
				}
				visited++
			}
			batch.allocate(bufferBytes)
			next, accepted, err := encoder.appendFrame(batch.wire, row, record)
			if err == nil && !accepted && len(staged) < cap(staged) {
				// The source can still hold a storage pin. If the
				// writer owns the remaining buffers, end this visit.
				select {
				case buffer := <-available:
					staged = staged[:len(staged)+1]
					batch = &staged[len(staged)-1]
					*batch = liveDelivery{buffer: buffer, wire: buffer[:0]}
					batch.allocate(bufferBytes)
					next, accepted, err = encoder.appendFrame(batch.wire, row, record)
				default:
				}
			}
			if !encodeStart.IsZero() {
				encodeSamples++
				encodeTime += time.Since(encodeStart)
			}
			if err != nil {
				stage = "encode"
			} else if accepted {
				batch.wire = next
				batch.rows++
			}
			return accepted, err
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
		staged = deliveries[:1]
		batch = &staged[0]
		*batch = liveDelivery{buffer: buffer, wire: buffer[:0]}
		var n int
		var err error
		stage = "read"
		if source != nil {
			tracing = trace.IsEnabled()
			visited, encodeSamples, encodeTime = 0, 0, 0
			region := trace.StartRegion(ctx, "tail.visit")
			n, err = source.VisitLiveBatch(ctx, liveBatchRows, visit)
			region.End()
		} else {
			if len(pending) == 0 {
				n, err = sub.NextBatch(ctx, rows)
				if err == nil {
					pending = rows[:n]
				}
			}
			if err == nil {
				stage = "encode"
				batch.allocate(bufferBytes)
				batch.wire, n, err = encoder.appendBatch(ctx, batch.wire, pending, nil)
				batch.rows = n
				clear(pending[:n])
				pending = pending[n:]
			}
		}
		if ctx.Err() != nil {
			return
		}
		if (n == 0 || staged[0].rows == 0) && err == nil {
			err = io.ErrNoProgress
		}
		for i, delivery := range staged {
			if delivery.rows == 0 {
				break
			}
			if trace.IsEnabled() {
				encodedRows += delivery.rows
				// Report the encoder sample totals once per storage visit.
				var samples int
				var elapsed time.Duration
				if i == 0 {
					samples, elapsed = encodeSamples, encodeTime
				}
				trace.Logf(ctx, "tail.encoded", "encoded-rows=%d rows=%d wire=%d encode-samples=%d sampled-encode-ns=%d",
					encodedRows, delivery.rows, len(delivery.wire), samples, elapsed.Nanoseconds())
			}
			if source != nil && len(delivery.wire) > bufferBytes {
				// Keep at most one oversized replay frame in flight. The
				// extra slots are for ordinary bounded deliveries.
				delivery.oversizedFlushed = make(chan struct{})
			}
			select {
			case <-ctx.Done():
				return
			case prepared <- delivery:
			}
			if delivery.oversizedFlushed != nil {
				select {
				case <-ctx.Done():
					return
				case <-delivery.oversizedFlushed:
				}
			}
		}
		clear(staged)
		if err == io.EOF {
			return
		}
		if err != nil {
			// A source may report an error after visiting a verified prefix.
			// Deliver the complete frames before terminating the stream.
			select {
			case <-ctx.Done():
			case prepared <- liveDelivery{err: err, stage: stage}:
			}
			return
		}
	}
}

func (d *liveDelivery) allocate(bufferBytes int) {
	if d.buffer == nil {
		d.buffer = make([]byte, 0, bufferBytes)
		d.wire = d.buffer
	}
}
