package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

func TestLiveReplayChunk(t *testing.T) {
	makeRow := func(i, bytes int) store.Row {
		return store.Row{TS: time.Unix(0, int64(i)).UTC(), Line: strings.Repeat("x", bytes)}
	}
	rows := []store.Row{makeRow(0, 150<<10), makeRow(1, 150<<10), makeRow(2, 150<<10), makeRow(3, 150<<10)}
	for i, order := range [][]int{{0, 1, 2, 3}, {3, 2, 1, 0}, {2, 0, 3, 1}} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			const from = 44
			dst := make([]store.Row, len(rows))
			chunk := liveReplayChunk{from: from, rows: dst}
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
		first, second := makeRow(0, liveReplayBytes+1), makeRow(1, 0)
		chunk := liveReplayChunk{rows: dst}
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
		requireCheckpointOK(t, view.close())
		t.Fatal("replay bypassed the capture budget")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("capture wait = %v, want deadline exceeded", err)
	}
	held.Release()

	view, err = s.pinReplay(t.Context())
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, view.close())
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
			err = errors.Join(err, view.close(), errors.New("pinned view after cancellation"))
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
	s := retainedLive{owner: owner, queue: queue, next: queue.StartOrdinal()}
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

func TestLiveTailReplaysOverflowAcrossCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	owner, handler := eventServerWithControl(t, privateDataDir(t), 1<<30, true)
	owner.startMaintenance(true)
	t.Cleanup(owner.stopMaintenance)
	paused, resume := make(chan struct{}), make(chan struct{})
	var pins atomic.Uint64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tail" {
			w = &livePauseWriter{ResponseWriter: w, ctx: r.Context(), paused: paused, resume: resume,
				pins: &pins, budget: owner.budget}
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client := newServiceClient(server.Listener.Addr().String())
	appendRows := func(rows []store.Row) {
		t.Helper()
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(rows)), http.StatusNoContent)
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
	last := store.Row{TS: stamp.Add(-time.Hour), Line: "commit after replay"}
	const batchRows = 1000
	backlog := make([]store.Row, 5*batchRows)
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
	want := append([]store.Row{first}, backlog...)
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
	for batch := range slices.Chunk(backlog, batchRows) {
		appendRows(batch)
	}
	const cutoff = 2 + 4*batchRows
	liveSealControl(t, ctx, client, http.MethodPost, "start", cutoff)
	waitPackedCondition(t, ctx, func() bool {
		status := liveSealControl(t, ctx, client, http.MethodGet, "status", cutoff)
		return status.State == "complete" && status.Generation > 0 && status.CoveredRows == cutoff &&
			owner.budget.Usage().InUse[checkpoint.LiveCaptures] == 0
	})
	close(resume)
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
	if used := pins.Load(); used != 0 {
		t.Fatalf("tail retained %d capture pins into delivery", used)
	}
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
	ctx    context.Context
	paused chan<- struct{}
	resume <-chan struct{}
	pins   *atomic.Uint64
	budget *checkpoint.Budget
	clears int
}

func (w *livePauseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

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
	} else if w.clears >= 2 && w.pins != nil {
		w.pins.Store(max(w.pins.Load(), w.budget.Usage().InUse[checkpoint.LiveCaptures]))
	}
	return nil
}
