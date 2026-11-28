package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"bog/internal/store"
)

// LiveSubscription provides committed rows in publication order. Next must
// unblock when its context is canceled. The handler owns Close after admission.
type LiveSubscription interface {
	Next(context.Context) (store.Row, error)
	Close()
}

// Leave time for HTTP and retained storage to drain after a stalled live write.
const liveWriteTimeout = time.Second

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

		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		for {
			row, err := sub.Next(ctx)
			setLiveWriteDeadline(stream)
			if err != nil {
				// net/http still writes the end of the response on return.
				return
			}
			writeLiveString(w, "data: ")
			if err := enc.Encode(row); err != nil {
				panic(http.ErrAbortHandler)
			}
			writeLiveString(w, "\n")
			flushLive(stream)
		}
	})
}

func setLiveWriteDeadline(stream *http.ResponseController) {
	if err := stream.SetWriteDeadline(time.Now().Add(liveWriteTimeout)); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func writeLiveString(w http.ResponseWriter, text string) {
	if _, err := io.WriteString(w, text); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func flushLive(stream *http.ResponseController) {
	if err := stream.Flush(); err != nil {
		panic(http.ErrAbortHandler)
	}
	// An idle stream may outlive the server's ordinary WriteTimeout.
	if err := stream.SetWriteDeadline(time.Time{}); err != nil {
		panic(http.ErrAbortHandler)
	}
}
