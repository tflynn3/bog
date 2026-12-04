package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestLiveReplayChunk(t *testing.T) {
	makeRow := func(i, bytes int) store.Row {
		return store.Row{TS: time.Unix(0, int64(i)).UTC(), Line: strings.Repeat("x", bytes)}
	}
	rows := []store.Row{makeRow(0, 900<<10), makeRow(1, 900<<10), makeRow(2, 900<<10), makeRow(3, 900<<10)}
	for i, order := range [][]int{{0, 1, 2, 3}, {3, 2, 1, 0}, {2, 0, 3, 1}} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			const from = 44
			dst := make([]store.Row, len(rows))
			chunk := liveReplayChunk{from: from, rows: dst, seen: make([]bool, len(dst))}
			for _, i := range order {
				if err := chunk.add(from+uint64(i), rows[i]); err != nil {
					t.Fatal(err)
				}
			}
			if chunk.through() != from+3 || chunk.count != 3 || !slices.Equal(chunk.rows, rows[:3]) || dst[3] != (store.Row{}) {
				t.Fatalf("invalid ordinal prefix: through=%d count=%d", chunk.through(), chunk.count)
			}
		})
	}
	t.Run("oversize and empty", func(t *testing.T) {
		dst := make([]store.Row, 2)
		first, second := makeRow(0, liveReplayWindowBytes+1), makeRow(1, 0)
		chunk := liveReplayChunk{rows: dst, seen: make([]bool, len(dst))}
		if err := chunk.add(1, second); err != nil {
			t.Fatal(err)
		}
		if err := chunk.add(0, first); err != nil {
			t.Fatal(err)
		}
		if chunk.through() != 1 || chunk.count != 1 || dst[0] != first || dst[1] != (store.Row{}) {
			t.Fatal("large first row failed to displace the later row")
		}
	})
}

func TestLiveReplayResumesRefusedWireRecordAfterSelection(t *testing.T) {
	ctx := t.Context()
	owner, _ := eventServer(t, privateDataDir(t), 1<<30)
	queue, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	s := retainedLive{owner: owner, queue: queue, next: queue.StartOrdinal(), through: queue.StartOrdinal()}
	defer s.Close()

	stamp := packedJourneyStart
	queued := store.Row{TS: stamp, Line: strings.Repeat("q", (3<<20)+(768<<10))}
	for range 2 {
		requireCheckpointOK(t, owner.wal.Append(encodePackedJourneyBatch([]store.Row{queued}), []store.Row{queued}))
	}
	first, second := store.Row{TS: stamp, Line: "first 雪"}, store.Row{TS: stamp.Add(-time.Second), Line: "second \r\n"}
	// The third row pushes this entire frame past the queue budget.
	gap := []store.Row{first, second, {TS: stamp, Line: strings.Repeat("x", 768<<10)}}
	requireCheckpointOK(t, owner.wal.Append(encodePackedJourneyBatch(gap), gap))
	later := []store.Row{{TS: stamp.Add(-2 * time.Second), Line: "next WAL frame"}}
	requireCheckpointOK(t, owner.wal.Append(encodePackedJourneyBatch(later), later))
	for range 2 {
		n, err := s.VisitLiveBatch(ctx, 4, func(row store.Row, raw []byte) (bool, error) {
			if len(raw) != 0 || row != queued {
				t.Fatalf("wanted queued row, got %d decoded bytes and %d wire bytes", len(row.Line), len(raw))
			}
			return true, nil
		})
		requireCheckpointOK(t, err)
		if n != 1 {
			t.Fatalf("queued %d rows, want 1", n)
		}
	}

	var wire []byte
	n, err := s.VisitLiveBatch(ctx, 4, func(_ store.Row, raw []byte) (bool, error) {
		if wire != nil {
			return false, nil
		}
		wire = bytes.Clone(raw)
		return true, nil
	})
	requireCheckpointOK(t, err)
	var got store.Row
	requireCheckpointOK(t, json.Unmarshal(wire, &got))
	if n != 1 || s.next != 3 || got != first {
		t.Fatalf("first delivery = %d rows through %d, row %+v", n, s.next, got)
	}

	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 6}))
	requireCheckpointOK(t, owner.reclaim(ctx))
	if len(owner.retired) != 0 {
		t.Fatal("delivery kept the predecessor pinned")
	}
	n, err = s.VisitLiveBatch(ctx, 1, func(_ store.Row, raw []byte) (bool, error) {
		return true, json.Unmarshal(raw, &got)
	})
	requireCheckpointOK(t, err)
	if n != 1 || s.next != 4 || got != second || s.checkpointRows != nil {
		t.Fatalf("verified retry = %d rows through %d, row %+v", n, s.next, got)
	}
	n, err = s.VisitLiveBatch(ctx, 1, func(row store.Row, raw []byte) (bool, error) {
		if row != gap[2] || len(raw) != 0 {
			t.Fatal("oversized row did not follow the refused record")
		}
		return true, nil
	})
	requireCheckpointOK(t, err)
	if n != 1 {
		t.Fatalf("oversized delivery returned %d rows, want 1", n)
	}
	n, err = s.VisitLiveBatch(ctx, 1, func(_ store.Row, raw []byte) (bool, error) {
		return true, json.Unmarshal(raw, &got)
	})
	requireCheckpointOK(t, err)
	if n != 1 || s.next != 6 || got != later[0] {
		t.Fatalf("detached second frame = %d rows through %d, row %+v", n, s.next, got)
	}
}

func TestLiveReplayCaptureAdmissionCancellation(t *testing.T) {
	owner, _ := eventServer(t, privateDataDir(t), 1<<30)
	resource := checkpoint.LiveCaptures
	limit := owner.budget.Usage().Limit[resource]
	held, err := owner.budget.Reserve(t.Context(), resource, limit)
	requireCheckpointOK(t, err)
	t.Cleanup(held.Release)

	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	s := retainedLive{owner: owner}
	view, err := s.pinReplay(ctx)
	if view != nil {
		requireCheckpointOK(t, view.Close())
		t.Fatal("replay bypassed the capture budget")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("capture wait = %v, want deadline exceeded", err)
	}
	held.Release()

	view, err = s.pinReplay(t.Context())
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, view.Close())
	if used := owner.budget.Usage().InUse[resource]; used != 0 {
		t.Fatalf("capture admissions leaked %d slots", used)
	}
}

func TestLiveReplayCheckpointLockCancellation(t *testing.T) {
	owner, _ := eventServer(t, privateDataDir(t), 1<<30)
	owner.mu.Lock()
	release := sync.OnceFunc(owner.mu.Unlock)
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	s := retainedLive{owner: owner}
	done := make(chan error, 1)
	go func() {
		view, err := s.pinReplay(ctx)
		if view != nil {
			err = errors.Join(err, view.Close(), errors.New("pinned view after cancellation"))
		}
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting for checkpoint selection: %v", err)
		}
	case <-time.After(time.Second):
		release()
		<-done
		t.Fatal("pin acquisition waited for selection after cancellation")
	}
}

func TestLiveWALReplayWithCaptureBudgetExhausted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	owner, _ := eventServer(t, privateDataDir(t), 1<<30)
	queue, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	s := retainedLive{owner: owner, queue: queue, next: queue.StartOrdinal(), through: queue.StartOrdinal()}
	defer s.Close()
	resource := checkpoint.LiveCaptures
	held, err := owner.budget.Reserve(ctx, resource, owner.budget.Usage().Limit[resource])
	requireCheckpointOK(t, err)
	defer held.Release()

	ts := packedJourneyStart
	for i := range 3 {
		row := store.Row{TS: ts, Line: strings.Repeat(string(rune('a'+i)), 3<<20)}
		requireCheckpointOK(t, owner.wal.Append(encodePackedJourneyBatch([]store.Row{row}), []store.Row{row}))
	}
	var dst [2]store.Row
	for i := range 3 {
		n, err := s.NextBatch(ctx, dst[:])
		requireCheckpointOK(t, err)
		if n != 1 || dst[0].TS != ts || len(dst[0].Line) != 3<<20 || dst[0].Line[0] != byte('a'+i) {
			t.Fatalf("bad row at ordinal %d: count=%d length=%d", i, n, len(dst[0].Line))
		}
		clear(dst[:])
	}
	if s.next != 3 || s.through != s.next {
		t.Fatalf("next=%d replay end=%d, want both 3", s.next, s.through)
	}
}

func TestLiveTailFinishesVerifiedFramesAfterSelection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner, _ := eventServer(t, privateDataDir(t), 1<<30)
	queue, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	s := retainedLive{owner: owner, queue: queue, next: queue.StartOrdinal(), through: queue.StartOrdinal()}
	defer s.Close()

	stamp := packedJourneyStart
	appendRows := func(rows ...store.Row) {
		t.Helper()
		requireCheckpointOK(t, owner.wal.Append(encodePackedJourneyBatch(rows), rows))
	}
	queued := store.Row{TS: stamp, Line: strings.Repeat("q", (3<<20)+(768<<10))}
	appendRows(queued)
	appendRows(queued)
	// Two WAL frames overflow the queue. Timestamps run backward, so the
	// checkpoint's order differs from append order.
	gap := []store.Row{
		{TS: stamp, Line: strings.Repeat("first ", 180_000)},
		{TS: stamp.Add(-time.Second), Line: strings.Repeat("second ", 160_000)},
		{TS: stamp.Add(-2 * time.Second), Line: "last \" \\ 雪\r\n"},
	}
	appendRows(gap...)
	nextFrame := store.Row{TS: stamp.Add(-3 * time.Second), Line: strings.Repeat("extra", 150_000)}
	appendRows(nextFrame)
	var dst [1]store.Row
	read := func(want store.Row) {
		t.Helper()
		n, err := s.NextBatch(ctx, dst[:])
		requireCheckpointOK(t, err)
		if n != 1 || dst[0] != want {
			t.Fatalf("ordinal %d: received %d rows, exact match %t", s.next, n, dst[0] == want)
		}
		clear(dst[:])
	}
	read(queued)
	read(queued)
	read(gap[0])
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 6}))
	requireCheckpointOK(t, owner.reclaim(ctx))
	if len(owner.retired) != 0 || owner.checkpointStatus().Rows != 6 {
		t.Fatal("WAL replay kept its predecessor pinned during delivery")
	}

	last := store.Row{TS: stamp, Line: "queued after selection"}
	appendRows(last)
	read(gap[1])
	if s.checkpointRows != nil || s.next != 4 {
		t.Fatal("the verified frame was not drained as an append-order prefix")
	}
	read(gap[2])
	read(nextFrame)
	// A post-gap append stays queued while the old WAL frame and the
	// newly checkpointed range drain.
	n, err := s.VisitLiveBatch(ctx, 1, func(row store.Row, raw []byte) (bool, error) {
		if row != last || len(raw) != 0 {
			t.Fatalf("expected the queued row after checkpoint handoff, got %+v, replay JSON %t", row, len(raw) != 0)
		}
		return true, nil
	})
	requireCheckpointOK(t, err)
	if n != 1 {
		t.Fatalf("queued delivery = %d rows, want 1", n)
	}
}

func TestLiveTailReplaysRepeatedGapsAcrossCheckpoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	owner, handler := eventServerWithControl(t, privateDataDir(t), 1<<30, true)
	owner.startMaintenance(true)
	t.Cleanup(owner.stopMaintenance)
	paused, resume := make(chan struct{}), make(chan struct{})
	replaying, resumeReplay := make(chan struct{}), make(chan struct{})
	disconnected := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tail" {
			defer close(disconnected)
			w = &livePauseWriter{ResponseWriter: w, ctx: r.Context(), paused: paused, resume: resume,
				replaying: replaying, resumeReplay: resumeReplay}
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client := newServiceClient(server.Listener.Addr().String())
	appendRows := func(rows []store.Row) {
		t.Helper()
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, rows)), http.StatusNoContent)
	}
	stamp := packedJourneyStart
	appendRows([]store.Row{{TS: stamp, Line: "before subscribing"}})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/tail", nil)
	requireCheckpointOK(t, err)
	resp, err := server.Client().Do(req)
	requireCheckpointOK(t, err)
	var drain sync.WaitGroup
	defer func() {
		cancel()
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
		drain.Wait()
	}()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("tail returned %s %v", resp.Status, resp.Header)
	}
	reader := bufio.NewReader(resp.Body)
	ready, err := reader.ReadString('\n')
	requireCheckpointOK(t, err)
	blank, err := reader.ReadString('\n')
	requireCheckpointOK(t, err)
	if ready != "event: ready\n" || blank != "\n" {
		t.Fatalf("ready frame = %q %q", ready, blank)
	}

	first := store.Row{TS: stamp, Line: "fast path before overflow"}
	between := store.Row{TS: stamp.Add(-2 * time.Hour), Line: "commit while the first replay is in flight"}
	last := store.Row{TS: stamp.Add(-time.Hour), Line: "commit after replay"}
	const batchRows = 1000
	const waveRows = 5 * batchRows
	backlog := make([]store.Row, 2*waveRows)
	padding := strings.Repeat("x", 3000)
	for i := range backlog {
		// Timestamp visits reverse append order within each batch. The
		// duplicate pair must still occupy two positions on the wire.
		backlog[i] = store.Row{TS: stamp.Add(-time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("row=%04d \"quote\" \\ <&雪>\r\n\t %s", i, padding)}
	}
	backlog[42] = backlog[41]
	backlog[43].TS = time.Time{}
	backlog[2*batchRows].TS = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	// Leave one overflowed batch per wave in the WAL as plain ASCII.
	// Exercise verified wire records and decoded checkpoint records on
	// the same HTTP stream, including the switch back to queued delivery.
	for _, batch := range []int{4, 9} {
		for i := batch * batchRows; i < (batch+1)*batchRows; i++ {
			backlog[i].Line = fmt.Sprintf("plain row=%04d %s", i, padding)
		}
	}
	want := slices.Concat([]store.Row{first}, backlog[:waveRows], []store.Row{between}, backlog[waveRows:])
	backlogRead := make(chan struct{})
	result := make(chan error, 1)
	drain.Go(func() {
		for i, row := range want {
			got, err := readLiveReplayRow(reader)
			if err != nil || got != row {
				result <- fmt.Errorf("SSE row %d timestamp %v and %d bytes, exact match %t, read error %v", i, got.TS, len(got.Line), got == row, err)
				return
			}
		}
		close(backlogRead)
		got, err := readLiveReplayRow(reader)
		if err == nil && got != last {
			err = fmt.Errorf("after catch-up got %q, want %q", got.Line, last.Line)
		}
		result <- err
	})
	appendRows([]store.Row{first})
	select {
	case <-paused:
	case err := <-result:
		t.Fatalf("stream ended before it paused: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// More than 8 MiB accumulates while the handler is between writes. Once
	// the checkpoint is selected the gap lives in both storage members.
	publish := func(cutoff int, prior uint64) {
		t.Helper()
		liveSealControl(t, ctx, client, http.MethodPost, "start", cutoff)
		waitPackedCondition(t, ctx, func() bool {
			status := liveSealControl(t, ctx, client, http.MethodGet, "status", cutoff)
			return status.State == "complete" && status.Generation > prior && status.CoveredRows == uint64(cutoff) &&
				owner.budget.Usage().InUse[checkpoint.LiveCaptures] == 0
		})
	}
	for batch := range slices.Chunk(backlog[:waveRows], batchRows) {
		appendRows(batch)
	}
	const firstCutoff = 2 + 4*batchRows
	publish(firstCutoff, 0)
	firstGeneration := liveSealControl(t, ctx, client, http.MethodGet, "status", firstCutoff).Generation
	close(resume)
	select {
	case <-replaying:
	case err := <-result:
		t.Fatalf("stream ended before checkpoint replay paused: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The next delivery may be preparing concurrently. Its pin and the
	// current delivery's pin must both drain while the socket remains held.
	waitPackedCondition(t, ctx, func() bool {
		return owner.budget.Usage().InUse[checkpoint.LiveCaptures] == 0
	})
	appendRows([]store.Row{between})
	for batch := range slices.Chunk(backlog[waveRows:], batchRows) {
		appendRows(batch)
	}
	// Select another generation while the first replay delivery is held.
	// Commits beyond that replay horizon form another gap covering both
	// the successor checkpoint and its remaining WAL suffix.
	publish(3+waveRows+4*batchRows, firstGeneration)
	close(resumeReplay)
	select {
	case <-backlogRead:
	case err := <-result:
		t.Fatalf("could not recover the queued rows: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	appendRows([]store.Row{last})
	select {
	case err := <-result:
		requireCheckpointOK(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case <-disconnected:
	case <-time.After(time.Second):
		t.Fatal("tail handler did not release its subscription after disconnect")
	}
	for range 4 {
		sub, err := owner.wal.SubscribeLiveWithReplay()
		requireCheckpointOK(t, err)
		t.Cleanup(sub.Close)
	}
	if sub, err := owner.wal.SubscribeLiveWithReplay(); !errors.Is(err, wal.ErrLiveCapacity) {
		if sub != nil {
			sub.Close()
		}
		t.Fatalf("fifth subscriber received %v, want capacity refusal", err)
	}
}

func TestLiveTailStalledSocketReleasesListenerSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner, handler := eventServer(t, privateDataDir(t), 1<<30)
	finished := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tail" {
			defer close(finished)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	var dialer net.Dialer
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if err := conn.(*net.TCPConn).SetReadBuffer(4096); err != nil {
			return nil, errors.Join(err, conn.Close())
		}
		return conn, nil
	}}
	t.Cleanup(transport.CloseIdleConnections)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/tail", nil)
	requireCheckpointOK(t, err)
	resp, err := (&http.Client{Transport: transport}).Do(req)
	requireCheckpointOK(t, err)
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tail returned %s", resp.Status)
	}
	reader := bufio.NewReader(resp.Body)
	for _, want := range []string{"event: ready\n", "\n"} {
		got, err := reader.ReadString('\n')
		if err != nil || got != want {
			t.Fatalf("ready = %q (%v), want %q", got, err, want)
		}
	}
	for range 3 {
		sub, err := owner.wal.SubscribeLiveWithReplay()
		requireCheckpointOK(t, err)
		t.Cleanup(sub.Close)
	}

	client := newServiceClient(server.Listener.Addr().String())
	rows := []store.Row{{TS: packedJourneyStart, Line: strings.Repeat("x", 3<<20)}}
	batch := string(encodePackedJourneyBatch(rows))
	for range 3 {
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", batch, http.StatusNoContent)
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("stalled tail did not release its subscription before client disconnect")
	}
	if pins := owner.budget.Usage().InUse[checkpoint.LiveCaptures]; pins != 0 {
		t.Fatalf("stalled stream left %d checkpoint captures", pins)
	}
	sub, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	sub.Close()
}

func readLiveReplayRow(reader *bufio.Reader) (row store.Row, err error) {
	frame, err := reader.ReadString('\n')
	if err != nil {
		return row, err
	}
	blank, err := reader.ReadString('\n')
	if err != nil {
		return row, err
	}
	data, ok := strings.CutPrefix(frame, "data: ")
	if !ok || blank != "\n" {
		return row, errors.New("malformed SSE row")
	}
	err = json.Unmarshal([]byte(data), &row)
	return row, err
}

type livePauseWriter struct {
	http.ResponseWriter
	ctx          context.Context
	paused       chan<- struct{}
	resume       <-chan struct{}
	replaying    chan<- struct{}
	resumeReplay <-chan struct{}
	clears       int
}

func (w *livePauseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *livePauseWriter) Write(body []byte) (int, error) {
	// Exactly two 3 MiB batches fit the first queue. Pause inside the
	// first checkpoint delivery, after its storage pin was released.
	if w.replaying != nil && bytes.Contains(body, []byte(`"line":"row=2000 `)) {
		stream := http.NewResponseController(w.ResponseWriter)
		if err := stream.SetWriteDeadline(time.Time{}); err != nil {
			return 0, err
		}
		close(w.replaying)
		w.replaying = nil
		select {
		case <-w.resumeReplay:
		case <-w.ctx.Done():
			return 0, w.ctx.Err()
		}
		if err := stream.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
			return 0, err
		}
	}
	return w.ResponseWriter.Write(body)
}

func (w *livePauseWriter) SetWriteDeadline(deadline time.Time) error {
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(deadline); err != nil {
		return err
	}
	if deadline.IsZero() {
		w.clears++
		if w.clears == 2 {
			close(w.paused)
			select {
			case <-w.resume:
			case <-w.ctx.Done():
				return w.ctx.Err()
			}
		}
	}
	return nil
}
