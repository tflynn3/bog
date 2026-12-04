package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/trace"
	"sync"
	"time"
)

const (
	// Renew the socket deadline after each flushed piece of a delivery.
	// One prepared delivery can take several writes on a small TCP window.
	liveWriteBytes     = 64 << 10
	liveFastWriteBytes = 256 << 10
	// A previously fast replay client can slow down inside Write or Flush.
	// Cap each piece so the transport can observe progress and adapt sooner.
	liveReplayWriteBytes = 16 << 10
	// Limit how many bytes must fit in a backed-up socket before delivery
	// can acknowledge progress and renew its deadline.
	liveSlowWriteBytes = 8 << 10
	liveSlowWrite      = 25 * time.Millisecond
	liveFastWrites     = 8
	liveWriteTimeout   = 2 * time.Second
	// Retained replay can catch up after a longer transient reader stall.
	// Shutdown interrupts a blocked write independently of this budget.
	liveReplayWriteTimeout = 4 * time.Second
	// Cover several fast replay chunks with one socket deadline. The slack
	// gives each chunk at least the full progress budget between renewals.
	liveReplayDeadlineSlack = 2 * time.Millisecond
)

func writeLiveString(w io.Writer, text string) {
	if n, err := io.WriteString(w, text); err != nil || n != len(text) {
		panic(http.ErrAbortHandler)
	}
}

type liveTransport struct {
	stream        *http.ResponseController
	timeout       time.Duration
	mu            sync.Mutex // Serializes deadline updates with process shutdown.
	writing       bool       // Protected by mu.
	chunkBytes    int        // Owned by the handler.
	maxChunkBytes int
	fast          int
}

func (t *liveTransport) beginWrite(ctx context.Context, started time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := started.Add(t.timeout)
	if t.timeout == liveReplayWriteTimeout {
		deadline = deadline.Add(liveReplayDeadlineSlack)
	}
	defer trace.StartRegion(ctx, "tail.arm-write-deadline").End()
	if err := t.stream.SetWriteDeadline(deadline); err != nil {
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
	var renewAt time.Time
	for flushed < len(wire) {
		chunk := wire[flushed:min(len(wire), flushed+t.chunkBytes)]
		start := time.Now()
		if start.Before(renewAt) {
			// Shutdown can still interrupt the write using the deadline
			// armed by the first chunk.
			if err := ctx.Err(); err != nil {
				return flushed, err
			}
		} else {
			if err := t.beginWrite(ctx, start); err != nil {
				return flushed, fmt.Errorf("set write deadline: %w", err)
			}
			if t.timeout == liveReplayWriteTimeout {
				renewAt = start.Add(liveReplayDeadlineSlack)
			}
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
		elapsed := time.Since(start)
		if tracing {
			rows += bytes.Count(chunk, []byte("\n\n"))
			if flushed > 0 && wire[flushed-1] == '\n' && chunk[0] == '\n' {
				rows++
			}
			trace.Logf(ctx, "tail.flush-progress", "rows=%d wire=%d", rows, flushed+n)
		}
		flushed += n
		t.observeWrite(n, elapsed)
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
	case t.chunkBytes < t.maxChunkBytes && n == t.chunkBytes:
		t.fast++
		if t.fast == liveFastWrites {
			t.chunkBytes, t.fast = min(t.maxChunkBytes, t.chunkBytes*8), 0
		}
	}
}

func flushLive(stream *http.ResponseController) {
	if err := stream.Flush(); err != nil {
		panic(http.ErrAbortHandler)
	}
}
