package httpapi

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

func TestLiveGzipNegotiation(t *testing.T) {
	for _, tc := range []struct {
		accept []string
		want   bool
	}{
		{nil, false},
		{[]string{"identity"}, false},
		{[]string{"br, gzip, deflate"}, true},
		{[]string{"br", "GZIP; q=0.5"}, true},
		{[]string{"gzip; q=0, *; q=1"}, false},
		{[]string{"gzip; q=0.25, identity; q=0.5"}, false},
		{[]string{"gzip; q=NaN"}, false},
		{[]string{"gzip; q=1.1"}, false},
		{[]string{"gzip; nonsense"}, false},
	} {
		header := http.Header{"Accept-Encoding": tc.accept}
		if got := acceptsLiveGzip(header); got != tc.want {
			t.Errorf("Accept-Encoding %q selected gzip=%t, want %t", tc.accept, got, tc.want)
		}
	}
}

func TestLiveGzipFlushesAndCompletesStream(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	source := &testLiveSource{make(chan store.Row, 1), make(chan struct{})}
	server := httptest.NewServer(NewLiveHandler(ctx, func() (LiveSubscription, error) { return source, nil }))
	// Stop the handler before waiting for the listener.
	defer func() {
		stop()
		server.Close()
	}()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept-Encoding", "gzip")
	client := server.Client()
	client.Timeout = 5 * time.Second
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Encoding") != "gzip" ||
		resp.Header.Get("Vary") != "Accept-Encoding" {
		t.Fatalf("negotiated response: %s %v", resp.Status, resp.Header)
	}
	compressed, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := compressed.Close(); err != nil {
			t.Error(err)
		}
	}()
	reader := bufio.NewReader(compressed)
	read := func(want string) {
		t.Helper()
		if got, err := reader.ReadString('\n'); err != nil || got != want {
			t.Fatalf("SSE line %q, want %q (%v)", got, want, err)
		}
	}
	read("event: ready\n")
	read("\n")
	stamp := time.Date(2026, 12, 3, 12, 0, 0, 42, time.UTC)
	// Publish each row only after receiving the preceding complete frame.
	// A missing flush in either layer stalls this test at the client.
	for _, want := range []store.Row{
		{TS: stamp, Line: strings.Repeat("repetitive <service> ", 20000)},
		{TS: stamp.Add(-time.Hour), Line: "escaped \"quote\"\r\n雪"},
	} {
		source.rows <- want
		data, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		data, ok := strings.CutPrefix(data, "data: ")
		var got store.Row
		if err := json.Unmarshal([]byte(data), &got); err != nil || !ok || got != want {
			t.Fatalf("incorrect compressed frame: timestamp %v, %d line bytes, decode error %v", got.TS, len(got.Line), err)
		}
		read("\n")
	}
	stop()
	if _, err := reader.ReadByte(); err != io.EOF {
		t.Fatalf("compressed stream did not finish with a complete trailer: %v", err)
	}
	waitForAdmission(t, source.closed, "compressed stream to close")
}

type liveWriteProbe struct {
	*httptest.ResponseRecorder
	deadline   time.Time
	chunks     []int
	calls      int
	fail       error
	afterWrite func()
}

func (w *liveWriteProbe) SetWriteDeadline(at time.Time) error {
	w.deadline = at
	w.calls++
	return nil
}

func (w *liveWriteProbe) Write(p []byte) (int, error) {
	if w.deadline.IsZero() || w.calls <= len(w.chunks) {
		return 0, errors.New("socket write did not have a fresh deadline")
	}
	w.chunks = append(w.chunks, len(p))
	if w.afterWrite != nil {
		w.afterWrite()
	}
	if w.fail != nil {
		return len(p) / 2, w.fail
	}
	return len(p), nil
}

func TestLiveSocketDeliveryChecksProgressAndErrors(t *testing.T) {
	wire := make([]byte, 2*liveWriteChunkBytes+1)
	t.Run("renews each bounded write", func(t *testing.T) {
		w := &liveWriteProbe{ResponseRecorder: httptest.NewRecorder()}
		if err := newLiveResponse(w).deliver(t.Context(), wire); err != nil {
			t.Fatal(err)
		}
		if len(w.chunks) != 3 || w.chunks[0] != liveWriteChunkBytes ||
			w.chunks[1] != liveWriteChunkBytes || w.chunks[2] != 1 ||
			!w.Flushed || !w.deadline.IsZero() {
			t.Fatalf("socket chunks %v, flushed=%t, deadline=%v", w.chunks, w.Flushed, w.deadline)
		}
	})
	t.Run("stops on partial write failure", func(t *testing.T) {
		failure := errors.New("lost peer")
		w := &liveWriteProbe{ResponseRecorder: httptest.NewRecorder(), fail: failure}
		err := newLiveResponse(w).deliver(t.Context(), wire)
		if !errors.Is(err, failure) || len(w.chunks) != 1 || w.Flushed {
			t.Fatalf("after failure: error=%v chunks=%v flushed=%t", err, w.chunks, w.Flushed)
		}
	})
	t.Run("stops on cancellation between writes", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		w := &liveWriteProbe{ResponseRecorder: httptest.NewRecorder(), afterWrite: cancel}
		err := newLiveResponse(w).deliver(ctx, wire)
		if !errors.Is(err, context.Canceled) || len(w.chunks) != 1 || w.Flushed {
			t.Fatalf("after cancellation: error=%v chunks=%v flushed=%t", err, w.chunks, w.Flushed)
		}
	})
}
