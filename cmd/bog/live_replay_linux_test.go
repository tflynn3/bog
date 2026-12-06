package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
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
	owner, handler := eventServer(t, privateDataDir(t), 1<<30)
	row := eventTestRow(0, "/replay")
	if res := eventRequest(t, handler, http.MethodPost, "/ingest", row); res.Code != http.StatusNoContent {
		t.Fatalf("ingest = %d %q", res.Code, res.Body)
	}
	requireCheckpointOK(t, owner.compact(t.Context(), compactionJob{cutoff: 1}))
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

func TestLiveReplayCheckpointSelectionCancellation(t *testing.T) {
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

func TestLiveReplayWaitsForCheckpointCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner, handler := eventServer(t, privateDataDir(t), 1<<30)
		row := eventTestRow(0, "/replay")
		if res := eventRequest(t, handler, http.MethodPost, "/ingest", row); res.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", res.Code, res.Body)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := retainedLive{owner: owner, through: 1}
		done := make(chan error, 1)
		go func() { done <- s.stageReplayCheckpoint(ctx) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("replay completed before the checkpoint covered its ordinal: %v", err)
		default:
		}
		if used := owner.budget.Usage().InUse[checkpoint.LiveCaptures]; used != 0 {
			t.Fatalf("waiting replay retained %d history captures", used)
		}

		requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 1}))
		requireCheckpointOK(t, <-done)
		if !slices.Equal(s.staged, []store.Row{row}) {
			t.Fatalf("staged rows = %v, want %v", s.staged, row)
		}
	})
}

func TestLiveReplayCoveredPrefixDuringSelection(t *testing.T) {
	owner, handler := eventServer(t, privateDataDir(t), 1<<30)
	queue, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	defer queue.Close()
	first, second := eventTestRow(2, "/target"), eventTestRow(1, "/target")
	for _, row := range []store.Row{first, second} {
		if res := eventRequest(t, handler, http.MethodPost, "/ingest", row); res.Code != http.StatusNoContent || res.Body.Len() != 0 {
			t.Fatalf("ingest = %d %q", res.Code, res.Body)
		}
	}
	requireCheckpointOK(t, owner.compact(t.Context(), compactionJob{cutoff: 1}))

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	s := retainedLive{owner: owner, queue: queue, through: 2}
	// Hold selection while replay of the already selected prefix proceeds.
	owner.mu.Lock()
	err = s.stageReplayCheckpoint(ctx)
	owner.mu.Unlock()
	requireCheckpointOK(t, err)
	if !slices.Equal(s.staged, []store.Row{first}) {
		t.Fatalf("replay crossed the pinned checkpoint boundary: %v", s.staged)
	}
	if used := owner.budget.Usage().InUse[checkpoint.LiveCaptures]; used != 0 {
		t.Fatalf("staged replay retained %d history captures", used)
	}

	requireCheckpointOK(t, owner.compact(t.Context(), compactionJob{cutoff: 2}))
	var got []store.Row
	visit := func(row store.Row, _ []byte) (bool, error) {
		got = append(got, row)
		return true, nil
	}
	n, err := s.VisitLiveBatch(ctx, 2, visit)
	requireCheckpointOK(t, err)
	if n != 1 || !slices.Equal(got, []store.Row{first}) {
		t.Fatalf("staged prefix delivery = %d rows %v", n, got)
	}
	requireCheckpointOK(t, s.stageReplayCheckpoint(ctx))
	n, err = s.VisitLiveBatch(ctx, 2, visit)
	requireCheckpointOK(t, err)
	if n != 1 || s.next != s.through || !slices.Equal(got, []store.Row{first, second}) {
		t.Fatalf("successor replay = %d rows, delivered %v, ending at %d of %d", n, got, s.next, s.through)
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

func TestLiveTailReplaysOffloadedGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	objects, objectServer := startLiveArchiveObjects(t)
	cfg := config{
		dir: privateDataDir(t), archiveURL: objectServer.URL + "/logs/test",
		maxResponseBytes: httpapi.DefaultQueryMaxResponseBytes, queryConcurrency: httpapi.DefaultQueryConcurrency,
		queryWorkBudget: defaultRetainedQueryWork,
	}
	open := func() (*retained, http.Handler, func()) {
		t.Helper()
		storage, err := openServingStorage(ctx, cfg, nil)
		requireCheckpointOK(t, err)
		owner := storage.active
		probe, err := owner.root.Open(".")
		if err != nil {
			closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			t.Fatal(errors.Join(err, owner.close(closeCtx)))
		}
		lifetime, stop := context.WithCancel(ctx)
		handler, api := newStorageHandler(lifetime, cfg, storage, probe, false)
		shutdown := sync.OnceFunc(func() {
			stop()
			closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			if err := errors.Join(api.Close(closeCtx), probe.Close(), owner.close(closeCtx)); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(shutdown)
		return owner, handler, shutdown
	}
	owner, handler, shutdown := open()
	paused, resumeWrite := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tail" {
			w = &livePauseWriter{ResponseWriter: w, ctx: r.Context(), paused: paused, resume: resumeWrite}
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client := newServiceClient(server.Listener.Addr().String())
	ingest := func(rows ...store.Row) time.Time {
		t.Helper()
		_, body := client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(rows)), http.StatusNoContent)
		if len(body) != 0 {
			t.Fatalf("ingest receipt body has %d bytes", len(body))
		}
		return time.Now()
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/tail", nil)
	requireCheckpointOK(t, err)
	response, err := server.Client().Do(request)
	requireCheckpointOK(t, err)
	closeTail := sync.OnceFunc(func() {
		if err := response.Body.Close(); err != nil {
			t.Error(err)
		}
	})
	defer closeTail()
	reader := bufio.NewReader(response.Body)
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("tail response = %s %v", response.Status, response.Header)
	}
	for _, want := range []string{"event: ready\n", "\n"} {
		got, err := reader.ReadString('\n')
		if err != nil || got != want {
			t.Fatalf("tail ready = %q, %v, want %q", got, err, want)
		}
	}
	marker := store.Row{TS: eventEpoch, Line: "before the replay gap"}
	ingest(marker)
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal("tail did not pause after the first delivery")
	}
	currentTail := func() wal.FileIdentity {
		t.Helper()
		capture, err := owner.wal.Capture(ctx)
		requireCheckpointOK(t, err)
		id := capture.Identity()
		requireCheckpointOK(t, capture.Release())
		return id
	}
	previous := currentTail()
	const batchRows, archivedBatches = 600, 6
	backlog := make([]store.Row, (archivedBatches+1)*batchRows)
	padding := strings.Repeat("x", 3000)
	random := rand.NewChaCha8([32]byte{84, 4})
	var noise [1500]byte
	for i := range backlog {
		text := padding
		if i < batchRows {
			if n, err := random.Read(noise[:]); err != nil || n != len(noise) {
				t.Fatalf("generate fixture padding: %d bytes, %v", n, err)
			}
			text = hex.EncodeToString(noise[:])
		}
		backlog[i] = store.Row{TS: eventEpoch.Add(-time.Duration(i+1) * time.Millisecond),
			Line: fmt.Sprintf("gap %04d \\雪\r\n %s", i, text)}
	}
	coldIndex := archivedBatches*batchRows - 3
	cold := eventTestRow(1, "/target")
	cold.TS = backlog[coldIndex].TS
	backlog[coldIndex] = cold
	// Include equal timestamps and a true duplicate inside the archive gap.
	backlog[archivedBatches*batchRows-1] = backlog[archivedBatches*batchRows-2]
	for batch := range slices.Chunk(backlog, batchRows) {
		ingest(batch...)
	}
	if !owner.wal.LiveReplayPending() {
		t.Fatal("the stalled tail did not overflow its bounded queue")
	}
	const cutoff = 1 + archivedBatches*batchRows
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: cutoff}))
	if currentTail() == previous {
		t.Fatal("checkpoint did not replace the WAL inode")
	}
	manifestWire, _, err := owner.readManifest(owner.manifest)
	requireCheckpointOK(t, err)
	manifest, _, err := checkpoint.DecodeManifest(manifestWire)
	requireCheckpointOK(t, err)
	values := url.Values{"before": {eventEpoch.Add(time.Second).Format(time.RFC3339Nano)}}
	offloadClient := client
	offloadClient.http = &http.Client{Timeout: 5 * time.Second, Transport: client.http.Transport}
	_, body := offloadClient.expectResponseContext(t, ctx, http.MethodPost, "/archive/offload?"+values.Encode(), "", http.StatusOK)
	var receipt history.ArchiveReceipt
	requireCheckpointOK(t, json.Unmarshal(body, &receipt))
	if receipt.NewRows != cutoff || receipt.ArchivedRows != cutoff {
		t.Fatalf("offload receipt = %+v, want %d rows", receipt, cutoff)
	}
	requireCheckpointOK(t, owner.reclaim(ctx))
	for _, run := range manifest.Segments {
		if _, err := os.Stat(filepath.Join(cfg.dir, run.Name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("offloaded run %s still local: %v", run.Name, err)
		}
	}
	// The first timestamp-ordered record is the run's last append ordinal.
	// A replay window needing just that record should leave later ranges alone.
	first := manifest.Segments[0]
	if first.ArchiveRows < 2 || int(first.ArchiveRows) > len(backlog) {
		t.Fatalf("unexpected first run extent: %d rows", first.ArchiveRows)
	}
	ordinal := uint64(first.ArchiveRows) - 1
	objects.mu.Lock()
	getsBefore := objects.getCount
	objects.mu.Unlock()
	narrow := retainedLive{owner: owner, next: ordinal, through: ordinal + 1}
	requireCheckpointOK(t, narrow.stageReplayCheckpoint(ctx))
	if !slices.Equal(narrow.staged, []store.Row{backlog[ordinal-1]}) {
		t.Fatal("narrow replay did not recover the exact archived ordinal")
	}
	objects.mu.Lock()
	gets := objects.getCount - getsBefore
	objects.mu.Unlock()
	ranges := (int(first.Size) + history.ArchiveRangeSize - 1) / history.ArchiveRangeSize
	if gets == 0 || gets >= ranges {
		t.Fatalf("one-row replay fetched %d ranges from a %d-range run", gets, ranges)
	}
	t.Logf("narrow replay fetched %d of %d archived ranges", gets, ranges)
	objects.mu.Lock()
	objects.corrupt = true
	objects.mu.Unlock()
	invalid := retainedLive{owner: owner, next: ordinal, through: ordinal + 1}
	if err := invalid.stageReplayCheckpoint(ctx); !errors.Is(err, store.ErrArchiveUnavailable) || len(invalid.staged) != 0 {
		t.Fatalf("corrupt replay staged %d rows, error %v", len(invalid.staged), err)
	}
	objects.mu.Lock()
	objects.corrupt = false
	objects.mu.Unlock()
	if used := owner.budget.Usage().InUse[checkpoint.LiveCaptures]; used != 0 {
		t.Fatalf("completed and rejected replay left %d history captures", used)
	}
	if !t.Run("cancel held replay", func(t *testing.T) {
		held := &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
		objects.hold.Store(held)
		readCtx, stopRead := context.WithCancel(ctx)
		replay := retainedLive{owner: owner, next: ordinal, through: ordinal + 1}
		var replayErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			replayErr = replay.stageReplayCheckpoint(readCtx)
		}()
		defer func() {
			objects.hold.CompareAndSwap(held, nil)
			stopRead()
			close(held.release)
			<-done
		}()
		select {
		case <-held.started:
		case <-done:
			t.Fatalf("replay completed before the held GET: %v", replayErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		stopRead()
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("canceled replay did not return with the GET held")
		}
		if !errors.Is(replayErr, context.Canceled) || len(replay.staged) != 0 {
			t.Fatalf("canceled replay staged %d rows: %v", len(replay.staged), replayErr)
		}
		if used := owner.budget.Usage().InUse[checkpoint.LiveCaptures]; used != 0 {
			t.Fatalf("canceled replay left %d history captures", used)
		}
		requireCheckpointOK(t, replay.stageReplayCheckpoint(ctx))
		if !slices.Equal(replay.staged, []store.Row{backlog[ordinal-1]}) {
			t.Fatal("replay retry did not deliver the canceled ordinal exactly once")
		}
	}) {
		return
	}

	hot := eventTestRow(2, "/target")
	stopRow := store.Row{TS: eventEpoch.Add(3 * time.Second), Line: "after catch-up"}
	want := slices.Concat([]store.Row{marker}, backlog, []store.Row{hot, stopRow})
	hotVisible := make(chan time.Time, 1)
	streamResult := make(chan error, 1)
	var drain sync.WaitGroup
	drain.Go(func() {
		for i, row := range want {
			got, err := readLiveReplayRow(reader)
			if err != nil || got != row {
				streamResult <- fmt.Errorf("SSE ordinal %d: timestamp %v, %d line bytes, exact match %t, read error %v",
					i, got.TS, len(got.Line), got == row, err)
				return
			}
			if i == len(want)-2 {
				hotVisible <- time.Now()
			}
		}
		streamResult <- nil
	})
	defer func() {
		closeTail()
		drain.Wait()
	}()
	hold := &searchRangeHold{started: make(chan struct{}), release: make(chan struct{})}
	objects.hold.Store(hold)
	releaseRead := sync.OnceFunc(func() {
		objects.hold.CompareAndSwap(hold, nil)
		close(hold.release)
	})
	defer releaseRead()
	close(resumeWrite)
	select {
	case <-hold.started:
	case err := <-streamResult:
		t.Fatalf("stream stopped before reaching the offloaded replay gap: %v", err)
	case <-ctx.Done():
		t.Fatal("tail did not reach the offloaded replay gap")
	}
	ack := ingest(hot)
	const hotBounds = "start=2026-01-02T00:00:01Z&end=2026-01-02T00:00:03Z"
	const hotQuery = "/query?" + hotBounds
	const hotEvents = "/events?class_uid=4002&http_request.url.path=/target&" + hotBounds
	checkHot := func(h http.Handler) {
		t.Helper()
		raw := eventRequest(t, h, http.MethodGet, hotQuery)
		if raw.Code != http.StatusOK {
			t.Fatalf("hot raw query = %d %q", raw.Code, raw.Body)
		}
		requireRawEventRows(t, raw.Body, []store.Row{hot})
		requireEvents(t, eventRequest(t, h, http.MethodGet, hotEvents), hot)
	}
	checkHot(handler)
	releaseRead()
	select {
	case visible := <-hotVisible:
		t.Logf("ACK to SSE through the held archive gap: %s", visible.Sub(ack))
	case err := <-streamResult:
		t.Fatalf("stream stopped before the hot receipt became visible: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	ingest(stopRow)
	requireCheckpointOK(t, <-streamResult)
	drain.Wait()
	closeTail()
	server.Close()
	shutdown()

	_, recovered, _ := open()
	// The query order differs from the SSE order. Page through the whole
	// ledger after restart to reconcile every acknowledged row on both tiers.
	slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	values = url.Values{"start": {eventEpoch.Add(-time.Minute).Format(time.RFC3339Nano)},
		"end": {eventEpoch.Add(time.Minute).Format(time.RFC3339Nano)}, "limit": {"600"}, "page": {"1"}}
	for batch := range slices.Chunk(want, 600) {
		result := eventRequest(t, recovered, http.MethodGet, "/query?"+values.Encode())
		if result.Code != http.StatusOK {
			t.Fatalf("recovered query = %d %q", result.Code, result.Body)
		}
		requireRawEventRows(t, result.Body, batch)
		values.Del("page")
		values.Set("cursor", result.Header().Get("Bog-Next-Cursor"))
	}
	if values.Get("cursor") != "" {
		t.Fatal("recovered query has a continuation past the acknowledged ledger")
	}
	checkHot(recovered)
	values = url.Values{"start": {cold.TS.Format(time.RFC3339Nano)},
		"end": {cold.TS.Add(time.Millisecond).Format(time.RFC3339Nano)}, "class_uid": {"4002"}}
	requireEvents(t, eventRequest(t, recovered, http.MethodGet, "/events?"+values.Encode()), cold)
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
