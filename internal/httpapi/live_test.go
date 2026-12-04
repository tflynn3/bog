package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
		"  <tag>&雪\r\n\t\u2028\x00  ",
		strings.Repeat("a", liveBufferBytes) + " \"end\"",
	} {
		want := store.Row{TS: stamp, Line: line}
		got, err := encoder.appendRow([]byte("prefix"), want)
		if err != nil {
			t.Fatal(err)
		}
		data, ok := strings.CutPrefix(string(got), "prefixdata: ")
		if !ok || !strings.HasSuffix(data, "\n\n") || strings.Count(data, "\n") != 2 {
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
	records := make([][]byte, len(rows))
	wireRow, err := json.Marshal(rows[2])
	if err != nil {
		t.Fatal(err)
	}
	records[2] = wireRow
	decoded := slices.Clone(rows)
	decoded[2] = store.Row{} // A verified JSON record needs no decoded row.
	for _, want := range [][]store.Row{rows[:1], rows[1:2], rows[2:]} {
		wire, n, err := encoder.appendBatch(t.Context(), buffer, decoded, records)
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
		decoded, records = decoded[n:], records[n:]
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, n, err := encoder.appendBatch(ctx, buffer, []store.Row{{TS: stamp}}, nil); n != 0 || !errors.Is(err, context.Canceled) {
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

type failedLiveSource struct {
	*testLiveSource
	err error
}

func (s failedLiveSource) NextBatch(context.Context, []store.Row) (int, error) {
	return 0, s.err
}

func TestLiveHandlerDistinguishesReplayFailureFromEOF(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{name: "closed", err: io.EOF},
		{name: "replay failure", err: io.ErrUnexpectedEOF, want: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := failedLiveSource{&testLiveSource{closed: make(chan struct{})}, tc.err}
			server := httptest.NewServer(NewLiveHandler(t.Context(), func() (LiveSubscription, error) { return source, nil }))
			defer server.Close()
			client := server.Client()
			client.Timeout = 5 * time.Second
			resp, err := client.Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			if string(body) != "event: ready\n\n" || !errors.Is(err, tc.want) {
				t.Errorf("stream body = %q, read error = %v, want ready followed by %v", body, err, tc.want)
			}
			if err := resp.Body.Close(); err != nil {
				t.Error(err)
			}
			waitForAdmission(t, source.closed, "ended stream to release its subscription")
		})
	}
}

func TestLiveHandlerStalledWrite(t *testing.T) {
	lifetime, stop := context.WithCancel(t.Context())
	source := &testLiveSource{make(chan store.Row), make(chan struct{})}
	server := httptest.NewServer(NewReplayLiveHandler(lifetime, func() (LiveSubscription, error) { return source, nil }))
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

func TestLiveHandlerContinuesWhileSocketMakesProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	source := &testLiveSource{make(chan store.Row, 1), make(chan struct{})}
	server := httptest.NewUnstartedServer(NewLiveHandler(ctx, func() (LiveSubscription, error) { return source, nil }))
	sendBuffer := make(chan error, 1)
	server.Config.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		sendBuffer <- conn.(*net.TCPConn).SetWriteBuffer(4096)
		return ctx
	}
	server.Start()
	defer server.Close()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	select {
	case err := <-sendBuffer:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := conn.(*net.TCPConn).SetReadBuffer(16 << 10); err != nil {
		t.Fatal(err)
	}
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET /tail HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	reader := bufio.NewReader(resp.Body)
	for _, want := range []string{"event: ready\n", "\n"} {
		if line, err := reader.ReadString('\n'); err != nil || line != want {
			t.Fatalf("ready: got %q, want %q (%v)", line, want, err)
		}
	}

	// The small socket buffers force the server to wait for the reader.
	// This frame takes longer than a write deadline to drain in full.
	stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	row := store.Row{TS: stamp, Line: strings.Repeat("x", 448<<10)}
	source.rows <- row
	wire := make([]byte, len(`data: {"ts":"2026-01-02T00:00:00Z","line":""}`)+len(row.Line)+2)
	for chunk := range slices.Chunk(wire, 32<<10) {
		time.Sleep(160 * time.Millisecond)
		if _, err := io.ReadFull(reader, chunk); err != nil {
			t.Fatalf("stream ended while the reader was making progress: %v", err)
		}
	}
	data, ok := strings.CutPrefix(string(wire), "data: ")
	var got store.Row
	if err := json.Unmarshal([]byte(data), &got); err != nil || !ok || got != row || !strings.HasSuffix(data, "\n\n") {
		t.Fatalf("inexact SSE frame: got %d line bytes, want %d (%v)", len(got.Line), len(row.Line), err)
	}
	cancel()
	waitForAdmission(t, source.closed, "progressing stream to release its subscription")
}

type liveWriteProbe struct {
	*httptest.ResponseRecorder
	afterFlush                      func()
	writeErr, flushErr, deadlineErr error
	shortWrite                      bool
	deadlines, writes, flushes      int
}

func (p *liveWriteProbe) SetWriteDeadline(time.Time) error {
	p.deadlines++
	if p.deadlines == 2 {
		return p.deadlineErr
	}
	return nil
}

func (p *liveWriteProbe) Write(b []byte) (int, error) {
	p.writes++
	if p.writes == 2 {
		if p.writeErr != nil {
			return 0, p.writeErr
		}
		if p.shortWrite {
			return len(b) - 1, nil
		}
	}
	return len(b), nil
}

func (p *liveWriteProbe) FlushError() error {
	p.flushes++
	if p.flushes == 2 {
		return p.flushErr
	}
	if p.afterFlush != nil {
		p.afterFlush()
	}
	return nil
}

func TestLiveWriteBatchStopsAtLastFlushedChunk(t *testing.T) {
	failed := errors.New("test transport failed")
	wire := make([]byte, 2*liveWriteBytes+1)
	for _, tc := range []struct {
		name                                string
		probe                               liveWriteProbe
		wantErr                             error
		flushed, deadlines, writes, flushes int
	}{
		{name: "complete", flushed: len(wire), deadlines: 4, writes: 3, flushes: 3},
		{name: "deadline", probe: liveWriteProbe{deadlineErr: failed}, wantErr: failed, flushed: liveWriteBytes, deadlines: 2, writes: 1, flushes: 1},
		{name: "write", probe: liveWriteProbe{writeErr: failed}, wantErr: failed, flushed: liveWriteBytes, deadlines: 2, writes: 2, flushes: 1},
		{name: "short write", probe: liveWriteProbe{shortWrite: true}, wantErr: io.ErrShortWrite, flushed: liveWriteBytes, deadlines: 2, writes: 2, flushes: 1},
		{name: "flush", probe: liveWriteProbe{flushErr: failed}, wantErr: failed, flushed: liveWriteBytes, deadlines: 2, writes: 2, flushes: 2},
		{name: "cancel", wantErr: context.Canceled, flushed: liveWriteBytes, deadlines: 1, writes: 1, flushes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			probe := tc.probe
			probe.ResponseRecorder = httptest.NewRecorder()
			if tc.wantErr == context.Canceled {
				probe.afterFlush = cancel
			}
			transport := liveTransport{stream: http.NewResponseController(&probe), chunkBytes: liveWriteBytes}
			flushed, err := transport.writeBatch(ctx, &probe, wire)
			if !errors.Is(err, tc.wantErr) || flushed != tc.flushed || probe.deadlines != tc.deadlines || probe.writes != tc.writes || probe.flushes != tc.flushes {
				t.Fatalf("flushed=%d deadlines=%d writes=%d flushes=%d error=%v, want %d %d %d %d %v",
					flushed, probe.deadlines, probe.writes, probe.flushes, err, tc.flushed, tc.deadlines, tc.writes, tc.flushes, tc.wantErr)
			}
		})
	}
}

func TestLiveTransportAdaptsToSlowProgress(t *testing.T) {
	transport := liveTransport{chunkBytes: liveWriteBytes, maxChunkBytes: liveFastWriteBytes}
	transport.observeWrite(liveWriteBytes, liveSlowWrite)
	if size := transport.chunkBytes; size != liveSlowWriteBytes {
		t.Fatalf("slow write left chunk size at %d", size)
	}
	for range liveFastWrites {
		transport.observeWrite(liveSlowWriteBytes/2, 0)
	}
	if size := transport.chunkBytes; size != liveSlowWriteBytes {
		t.Fatalf("small deliveries raised chunk size to %d", size)
	}
	for range liveFastWrites {
		transport.observeWrite(liveSlowWriteBytes, 0)
	}
	if size := transport.chunkBytes; size != liveWriteBytes {
		t.Fatalf("steady writes left chunk size at %d", size)
	}
	for range liveFastWrites {
		transport.observeWrite(liveWriteBytes, 0)
	}
	if size := transport.chunkBytes; size != liveFastWriteBytes {
		t.Fatalf("fast writes left chunk size at %d", size)
	}
	transport.observeWrite(liveFastWriteBytes, liveSlowWrite)
	if size := transport.chunkBytes; size != liveSlowWriteBytes {
		t.Fatalf("renewed backpressure left chunk size at %d", size)
	}
}

func TestReplayLiveHandlerKeepsProgressThroughNarrowWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const frameBytes = 1024
		const fastRows = liveBufferBytes / frameBytes
		const totalRows = fastRows + 128
		var expected strings.Builder
		expected.WriteString("event: ready\n\n")
		source := &liveProgressSource{records: make([][]byte, totalRows)}
		epoch := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		for i := range source.records {
			ts := epoch.Add(-time.Duration(i) * time.Microsecond)
			prefix := fmt.Sprintf(`{"ts":%q,"line":"row %03d `, ts.Format(time.RFC3339Nano), i)
			record := prefix + strings.Repeat("x", frameBytes-len("data: \n\n")-len(prefix)-len(`"}`)) + `"}`
			source.records[i] = []byte(record)
			expected.WriteString("data: " + record + "\n\n")
		}
		writer := &liveProgressWriter{
			ResponseRecorder: httptest.NewRecorder(),
			fastUntil:        len("event: ready\n\n") + fastRows*frameBytes,
			released:         &source.released,
			frameBytes:       frameBytes,
		}
		handler := NewReplayLiveHandler(t.Context(), func() (LiveSubscription, error) { return source, nil })
		serve := func() (aborted bool) {
			defer func() {
				if failure := recover(); failure != nil {
					if failure != http.ErrAbortHandler {
						panic(failure)
					}
					aborted = true
				}
			}()
			handler.ServeHTTP(writer, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tail", nil))
			return false
		}
		if aborted := serve(); aborted || writer.Body.String() != expected.String() {
			t.Fatalf("replay sent %d of %d wire bytes, aborted=%t, write error=%v",
				writer.Body.Len(), expected.Len(), aborted, writer.writeErr)
		}
		if !source.closed {
			t.Fatal("replay subscription was left open")
		}
		if source.firstVisit != fastRows {
			t.Fatalf("prepared %d rows in the first visit, want %d", source.firstVisit, fastRows)
		}
	})
}

type liveProgressSource struct {
	records    [][]byte
	released   atomic.Int64
	firstVisit int
	closed     bool
	terminal   error
}

func (*liveProgressSource) NextBatch(context.Context, []store.Row) (int, error) {
	panic("expected the replay visitor")
}

func (s *liveProgressSource) Close() { s.closed = true }

func (s *liveProgressSource) VisitLiveBatch(_ context.Context, limit int, visit LiveBatchVisitor) (n int, err error) {
	defer func() {
		s.records = s.records[n:]
		if s.released.Load() == 0 {
			s.firstVisit = n
		}
		s.released.Add(int64(n))
	}()
	var scratch []byte
	for _, record := range s.records[:min(limit, len(s.records))] {
		scratch = append(scratch[:0], record...)
		ok, err := visit(store.Row{}, scratch)
		// The producer must copy borrowed records before the visit returns.
		clear(scratch)
		if !ok || err != nil {
			return n, err
		}
		n++
	}
	if n == len(s.records) {
		if s.terminal == nil {
			return n, io.EOF
		}
		return n, s.terminal
	}
	return n, nil
}

type liveProgressWriter struct {
	*httptest.ResponseRecorder
	deadline   time.Time
	writeErr   error
	released   *atomic.Int64
	fastUntil  int
	frameBytes int
}

func (w *liveProgressWriter) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	return nil
}

func (w *liveProgressWriter) Write(p []byte) (int, error) {
	end := w.Body.Len() + len(p)
	if end > len("event: ready\n\n")+int(w.released.Load())*w.frameBytes {
		w.writeErr = errors.New("socket acquired bytes before replay released them")
		return 0, w.writeErr
	}
	// After the fast prefix, the peer keeps reading 8 KiB at a time.
	// A 32 KiB write misses its deadline even as the peer makes progress.
	const step = 8 << 10
	slow := end - max(w.fastUntil, w.Body.Len())
	if slow > 0 {
		elapsed := time.Duration((slow+step-1)/step) * (1100 * time.Millisecond)
		remaining := time.Until(w.deadline)
		time.Sleep(min(elapsed, remaining))
		if elapsed >= remaining {
			w.writeErr = os.ErrDeadlineExceeded
			return 0, w.writeErr
		}
	}
	return w.ResponseRecorder.Write(p)
}

func TestReplayLiveHandlerDeliversVerifiedPrefixBeforeTerminalError(t *testing.T) {
	for _, tc := range []struct {
		name      string
		terminal  error
		clientErr error
	}{
		{name: "clean end"},
		{name: "replay failure", terminal: errors.New("verification failed"), clientErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stamp := time.Date(2026, 1, 2, 0, 0, 0, 123456789, time.UTC)
			var frames strings.Builder
			frames.WriteString("event: ready\n\n")
			source := &liveProgressSource{terminal: tc.terminal}
			for _, line := range []string{
				strings.Repeat("first", liveBufferBytes/8),
				strings.Repeat("second", liveBufferBytes/8),
				strings.Repeat("oversized\n", liveBufferBytes/8),
				"last\r\n雪",
			} {
				record, err := json.Marshal(store.Row{TS: stamp, Line: line})
				if err != nil {
					t.Fatal(err)
				}
				source.records = append(source.records, record)
				frames.WriteString("data: " + string(record) + "\n\n")
			}
			server := httptest.NewServer(NewReplayLiveHandler(t.Context(), func() (LiveSubscription, error) { return source, nil }))
			defer server.Close()
			client := server.Client()
			client.Timeout = 5 * time.Second
			resp, err := client.Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Error(closeErr)
			}
			if string(body) != frames.String() || !errors.Is(err, tc.clientErr) {
				t.Fatalf("read %d of %d exact wire bytes, error=%v, want %v", len(body), frames.Len(), err, tc.clientErr)
			}
		})
	}
}
