package httpapi

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"io"
	"net/http"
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
	liveBatchRows     = 512
	liveBufferBytes   = 64 << 10
	liveFlushInterval = 10 * time.Millisecond
	// Leave time for HTTP and storage to drain after a stalled write.
	liveWriteTimeout = time.Second
)

// NewLiveHandler streams newly published rows as SSE messages. The ready event
// acknowledges a successful subscription. Cancel lifetime before HTTP drain.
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
		writeLiveString(w, "event: ready\ndata: {}\n\n")
		flushLive(stream)
		clearLiveWriteDeadline(stream)

		output := bufio.NewWriterSize(w, liveBufferBytes)
		var record []byte
		var rows [liveBatchRows]store.Row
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
				record, err = appendLiveRow(record[:0], row)
				if err != nil {
					panic(http.ErrAbortHandler)
				}
				if n, err := output.Write(record); err != nil || n != len(record) {
					panic(http.ErrAbortHandler)
				}
				if cap(record) > liveBufferBytes {
					record = nil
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

func appendLiveRow(dst []byte, row store.Row) ([]byte, error) {
	dst = append(dst, `data: {"ts":"`...)
	dst, err := row.TS.AppendText(dst)
	if err != nil {
		return nil, err
	}
	dst = append(dst, `","line":`...)
	dst, err = jsontext.AppendQuote(dst, row.Line)
	if err != nil {
		return nil, err
	}
	return append(dst, "}\n\n"...), nil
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
