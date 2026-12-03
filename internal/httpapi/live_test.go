package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

type testLiveSource struct {
	rows   chan store.Row
	closed chan struct{}
}

func (s *testLiveSource) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	select {
	case dst[0] = <-s.rows:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	n := 1
	for n < len(dst) {
		select {
		case dst[n] = <-s.rows:
			n++
		default:
			return n, nil
		}
	}
	return n, nil
}

func (s *testLiveSource) Close() { close(s.closed) }

type testLiveWriter struct {
	*httptest.ResponseRecorder
	flushes int
	ready   string
	cancel  context.CancelFunc
}

func (w *testLiveWriter) SetWriteDeadline(time.Time) error { return nil }

func (w *testLiveWriter) Flush() {
	w.ResponseRecorder.Flush()
	w.flushes++
	if w.flushes == 1 {
		w.ready = w.Body.String()
	}
	if w.flushes == 2 {
		w.cancel()
	}
}

func TestLiveHandlerFlushesReadyAndDrainedBatch(t *testing.T) {
	const rows = "data: {\"ts\":\"2026-01-01T00:00:00Z\",\"line\":\"first\"}\n\n" +
		"data: {\"ts\":\"2026-01-01T00:00:00Z\",\"line\":\"second\"}\n\n" +
		"data: {\"ts\":\"2026-01-01T00:00:00Z\",\"line\":\"third\"}\n\n"
	for _, tc := range []struct {
		name  string
		scope projectCursorScope
		ready string
	}{
		{name: "standalone", ready: "event: ready\n\n"},
		{name: "project", scope: projectCursorScope{account: "reader", project: "a"}, ready: "event: ready\ndata: {}\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			source := &testLiveSource{make(chan store.Row, 3), make(chan struct{})}
			stamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			for _, line := range []string{"first", "second", "third"} {
				source.rows <- store.Row{TS: stamp, Line: line}
			}
			writer := &testLiveWriter{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
			handler := NewLiveHandler(ctx, func() (LiveSubscription, error) {
				if writer.flushes != 0 || writer.Body.Len() != 0 {
					t.Fatal("stream sent bytes before subscription registration")
				}
				return source, nil
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/tail", nil)
			if tc.scope.project != "" {
				req = req.WithContext(context.WithValue(req.Context(), projectCursorScopeKey{}, tc.scope))
			}
			handler.ServeHTTP(writer, req)

			if writer.ready != tc.ready {
				t.Fatalf("first flush = %q, want %q", writer.ready, tc.ready)
			}
			if got, want := writer.Body.String(), tc.ready+rows; writer.flushes != 2 || got != want {
				t.Fatalf("flushes=%d, body=%q, want %q", writer.flushes, got, want)
			}
			waitForAdmission(t, source.closed, "drained stream to close")
		})
	}
}

type blockedLiveWriter struct {
	*testLiveWriter
	ctx     context.Context
	entered chan struct{}
}

func (w *blockedLiveWriter) Write(p []byte) (int, error) {
	if w.flushes == 1 {
		close(w.entered)
		<-w.ctx.Done()
	}
	return w.ResponseRecorder.Write(p)
}

type singleLiveSource struct{ testLiveSource }

func (s *singleLiveSource) NextBatch(ctx context.Context, dst []store.Row) (int, error) {
	return s.testLiveSource.NextBatch(ctx, dst[:1])
}

func TestLiveHandlerStagesOneDeliveryWhileSocketIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	source := &singleLiveSource{testLiveSource{make(chan store.Row), make(chan struct{})}}
	writer := &blockedLiveWriter{
		testLiveWriter: &testLiveWriter{ResponseRecorder: httptest.NewRecorder(), cancel: func() {}},
		ctx:            ctx, entered: make(chan struct{}),
	}
	handler := NewLiveHandler(ctx, func() (LiveSubscription, error) { return source, nil })
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(writer, httptest.NewRequestWithContext(ctx, http.MethodGet, "/tail", nil))
	}()
	defer func() {
		cancel()
		<-done
	}()
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	send := func(line string) {
		t.Helper()
		select {
		case source.rows <- store.Row{TS: stamp, Line: line}:
		case <-ctx.Done():
			t.Fatalf("waiting for producer to take %q: %v", line, ctx.Err())
		}
	}
	send("first")
	waitForAdmission(t, writer.entered, "first delivery to reach the socket")
	send("second")
	select {
	case source.rows <- store.Row{TS: stamp, Line: "third"}:
		t.Fatal("producer drained beyond the one delivery available for staging")
	case <-time.After(25 * time.Millisecond):
	}
	// Cancellation must join preparation and release the subscription
	// even when the next complete delivery cannot reach the socket.
	cancel()
	waitForAdmission(t, source.closed, "stalled stream to release its subscription")
}

func TestAppendLiveRowRoundTrip(t *testing.T) {
	zone := time.FixedZone("test offset", 1*60*60+30*60)
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 6, zone)
	var encoder liveRowEncoder
	for _, line := range []string{
		"",
		"  <tag>&雪😀\r\n\t\b\f\u0085\u2028\u2029\x00  ",
		strings.Repeat("a", liveBufferBytes) + " \"end\"",
	} {
		want := store.Row{TS: stamp, Line: line}
		got, err := encoder.appendRow([]byte("prefix"), want)
		if err != nil {
			t.Fatal(err)
		}
		data, ok := strings.CutPrefix(string(got), "prefixdata: ")
		if !ok || !strings.HasSuffix(data, "\n\n") || strings.Count(data, "\n") != 2 ||
			strings.ContainsAny(data, "\u0085\u2028\u2029") {
			t.Fatal("invalid SSE frame")
		}
		var row store.Row
		if err := json.Unmarshal([]byte(data), &row); err != nil || !row.TS.Equal(stamp) || row.Line != line {
			t.Fatalf("SSE row failed round-trip: time=%s, line bytes=%d, error=%v", row.TS, len(row.Line), err)
		}
	}
	invalid := store.Row{TS: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}
	if _, err := encoder.appendRow(nil, invalid); err == nil {
		t.Fatal("encoded a timestamp outside RFC3339")
	}
}

func TestLiveWireBatchesPreserveRecordBoundaries(t *testing.T) {
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	escaped := strings.Repeat("\x00", liveBufferBytes/6+1)
	rows := []store.Row{
		{TS: stamp, Line: "small"},
		{TS: stamp.Add(-time.Hour), Line: escaped},
		{TS: stamp, Line: ""},
		{TS: stamp, Line: "quote \" backslash \\"},
	}
	var encoder liveRowEncoder
	buffer := make([]byte, 0, liveBufferBytes)
	for _, want := range [][]store.Row{rows[:1], rows[1:2], rows[2:]} {
		wire, n, err := encoder.appendBatch(t.Context(), buffer, rows)
		if err != nil || n != len(want) {
			t.Fatalf("encoded %d rows, want %d: %v", n, len(want), err)
		}
		frames := strings.Split(strings.TrimSuffix(string(wire), "\n\n"), "\n\n")
		if len(frames) != n {
			t.Fatalf("encoded %d complete frames, want %d", len(frames), n)
		}
		for i, frame := range frames {
			data, ok := strings.CutPrefix(frame, "data: ")
			var got store.Row
			if err := json.Unmarshal([]byte(data), &got); !ok || err != nil || got != want[i] {
				t.Fatalf("invalid row %d: SSE prefix=%t time=%s line bytes=%d error=%v", i, ok, got.TS, len(got.Line), err)
			}
		}
		rows = rows[n:]
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, n, err := encoder.appendBatch(ctx, buffer, []store.Row{{TS: stamp}}); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled encoder consumed %d rows, error=%v", n, err)
	}
}

func TestLiveTimestampCache(t *testing.T) {
	second := time.Date(2026, 1, 2, 23, 59, 59, 0, time.UTC)
	var encoder liveRowEncoder
	for _, stamp := range []time.Time{
		second, second.Add(1), second.Add(1001), second.Add(200 * time.Millisecond),
		second.Add(time.Second), second.Add(time.Second).Add(987654321),
		second.In(time.FixedZone("offset", -3600)), second, time.Time{},
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), time.Time{},
	} {
		want, wantErr := stamp.AppendText(nil)
		got, err := encoder.appendTime(nil, stamp)
		if (err == nil) != (wantErr == nil) || err == nil && string(got) != string(want) {
			t.Errorf("encode %v = %q, %v, want %q, %v", stamp, got, err, want, wantErr)
		}
	}
}

func TestLiveHandlerStream(t *testing.T) {
	lifetime, stop := context.WithCancel(t.Context())
	source := &testLiveSource{make(chan store.Row, 3), make(chan struct{})}
	server := httptest.NewUnstartedServer(NewLiveHandler(lifetime, func() (LiveSubscription, error) { return source, nil }))
	server.Config.WriteTimeout = 25 * time.Millisecond
	server.Start()
	defer server.Close()
	defer stop()
	client := server.Client()
	client.Timeout = 5 * time.Second
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("stream status=%d headers=%v", resp.StatusCode, resp.Header)
	}
	reader := bufio.NewReader(resp.Body)
	read := func() string {
		t.Helper()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return line
	}
	if a, b := read(), read(); a != "event: ready\n" || b != "\n" {
		t.Fatalf("ready framing: %q %q", a, b)
	}
	// The server's normal write deadline would expire during this idle period.
	time.Sleep(3 * server.Config.WriteTimeout)
	a := store.Row{TS: time.Date(2026, 1, 1, 0, 0, 0, 987654321, time.UTC), Line: "  <tag>&雪\r\n\t\u2028  "}
	b := store.Row{TS: a.TS.Add(-time.Hour), Line: "event: ready\n\ndata: injected"}
	for _, row := range []store.Row{a, a, b} {
		source.rows <- row
	}
	for _, want := range []store.Row{a, a, b} {
		line := read()
		data, valid := strings.CutPrefix(line, "data: ")
		var got store.Row
		if err := json.Unmarshal([]byte(data), &got); err != nil || !valid || got != want || read() != "\n" {
			t.Fatalf("row framing %q: %+v, %v", line, got, err)
		}
	}
	stop()
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("shutdown stream: %v", err)
	}
	waitForAdmission(t, source.closed, "shutdown to close live subscription")
}

func TestLiveHandlerAdmission(t *testing.T) {
	for _, tc := range []struct {
		method    string
		stopped   bool
		attempted bool
		status    int
	}{
		{http.MethodHead, false, false, http.StatusMethodNotAllowed},
		{http.MethodPost, false, false, http.StatusMethodNotAllowed},
		{http.MethodGet, true, false, http.StatusServiceUnavailable},
		{http.MethodGet, false, true, http.StatusServiceUnavailable},
	} {
		lifetime, stop := context.WithCancel(t.Context())
		if tc.stopped {
			stop()
		}
		attempt := make(chan struct{}, 1)
		server := httptest.NewServer(NewLiveHandler(lifetime, func() (LiveSubscription, error) {
			attempt <- struct{}{}
			return nil, errors.New("subscription refused")
		}))
		client := server.Client()
		client.Timeout = 5 * time.Second
		req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL, nil)
		if err != nil {
			stop()
			server.Close()
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		stop()
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		server.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != tc.status || resp.Header.Get("Content-Type") == "text/event-stream" || strings.Contains(string(body), "event: ready") || (len(attempt) != 0) != tc.attempted {
			t.Errorf("%s (stopped=%t): status=%d headers=%v body=%q subscriptions=%d", tc.method, tc.stopped, resp.StatusCode, resp.Header, body, len(attempt))
		}
	}
}

func TestLiveHandlerClientDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	source := &testLiveSource{nil, make(chan struct{})}
	server := httptest.NewServer(NewLiveHandler(ctx, func() (LiveSubscription, error) { return source, nil }))
	defer server.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	waitForAdmission(t, source.closed, "client disconnect to close live subscription")
}

func TestLiveHandlerStalledWrite(t *testing.T) {
	lifetime, stop := context.WithCancel(t.Context())
	source := &testLiveSource{make(chan store.Row), make(chan struct{})}
	server := httptest.NewServer(NewLiveHandler(lifetime, func() (LiveSubscription, error) { return source, nil }))
	defer server.Close()
	defer stop()

	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := conn.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET /tail HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(resp.Body)
	for _, want := range []string{"event: ready\n", "\n"} {
		if line, err := reader.ReadString('\n'); err != nil || line != want {
			t.Fatalf("ready: got %q, want %q (%v)", line, want, err)
		}
	}
	select {
	case source.rows <- store.Row{TS: time.Now().UTC(), Line: strings.Repeat("x", 4<<20)}:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not receive row")
	}
	select {
	case <-source.closed:
		t.Fatal("stream closed before shutdown")
	case <-time.After(25 * time.Millisecond):
	}
	stop()
	ctx, cancel := context.WithTimeout(t.Context(), 2500*time.Millisecond)
	defer cancel()
	if err := server.Config.Shutdown(ctx); err != nil {
		t.Fatalf("drain stalled stream: %v", err)
	}
	waitForAdmission(t, source.closed, "stalled write to close live subscription")
}
