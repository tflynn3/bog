package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

func TestLiveIngestContentionReplaysRecentRowsAcrossCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	owner, handler := eventServer(t, privateDataDir(t), 1<<30)
	// Start from a selected packed generation so the next cutover exercises
	// normal maintenance against the same catalog the query handlers use.
	seed := store.Row{TS: eventEpoch.Add(-time.Hour), Line: "before subscription"}
	if w := eventRequest(t, handler, http.MethodPost, "/ingest", seed); w.Code != http.StatusNoContent {
		t.Fatalf("seed ingest: HTTP %d %q", w.Code, w.Body)
	}
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 1}))
	requireCheckpointOK(t, owner.reclaim(ctx))

	queue, err := owner.wal.SubscribeLiveWithReplay()
	requireCheckpointOK(t, err)
	s := retainedLive{owner: owner, queue: queue, next: queue.StartOrdinal(), through: queue.StartOrdinal()}
	defer s.Close()
	ingest := func(rows ...store.Row) {
		t.Helper()
		if w := eventRequest(t, handler, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Fatalf("ingest: HTTP %d %q", w.Code, w.Body)
		}
	}
	queued := store.Row{TS: eventEpoch.Add(-time.Hour), Line: strings.Repeat("q", store.MaxBatch-(16<<10))}
	ingest(queued)
	ingest(queued)
	first := eventTestRow(3, "/target")
	second := eventTestRow(2, "/target")
	last := eventTestRow(4, "/target")
	padding := store.Row{TS: queued.TS, Line: strings.Repeat("x", 48<<10)}
	// Include an exact duplicate and reverse time order to distinguish SSE
	// append order from both raw and OCSF query order.
	ingest(first, second, second, padding)
	ingest(last)
	const endOfGap = 8
	checkSearch := func(want ...store.Row) {
		t.Helper()
		raw := eventRequest(t, handler, http.MethodGet, "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:10Z")
		if raw.Code != http.StatusOK {
			t.Fatalf("raw query: HTTP %d %q", raw.Code, raw.Body)
		}
		requireRawEventRows(t, raw.Body, want)
		events := eventRequest(t, handler, http.MethodGet, eventURL)
		if events.Code != http.StatusOK {
			t.Fatalf("OCSF query: HTTP %d %q", events.Code, events.Body)
		}
		requireRawEventRows(t, events.Body, want)
	}
	checkSearch(second, second, first, last)
	requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: endOfGap}))
	requireCheckpointOK(t, owner.reclaim(ctx))
	checkSearch(second, second, first, last)

	// Model cold reads holding every history capture. A replay of the
	// recent checkpointed rows should make progress independently.
	resource := checkpoint.LiveCaptures
	held, err := owner.budget.Reserve(ctx, resource, owner.budget.Usage().Limit[resource])
	requireCheckpointOK(t, err)
	defer held.Release()
	var dst [1]store.Row
	read := func(want store.Row) {
		t.Helper()
		n, err := s.NextBatch(ctx, dst[:])
		requireCheckpointOK(t, err)
		if n != 1 || dst[0] != want {
			t.Fatalf("ordinal %d: %d rows, exact match %t", s.next, n, dst[0] == want)
		}
		clear(dst[:])
	}
	read(queued)
	read(queued)
	wait, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	started := time.Now()
	var got []store.Row
	n, err := s.VisitLiveBatch(wait, 4, func(row store.Row, _ []byte) (bool, error) {
		if len(got) != 0 {
			return false, nil
		}
		got = append(got, row)
		return true, nil
	})
	stop()
	t.Logf("first checkpointed row with history capture budget held: %s", time.Since(started))
	requireCheckpointOK(t, err)
	if n != 1 || !slices.Equal(got, []store.Row{first}) || s.through != endOfGap {
		t.Fatalf("first replay delivery = %d rows, %v, gap through %d", n, got, s.through)
	}

	// Refill concurrently until both old cache entries are evicted. The
	// refused row remains staged. An unstaged cache miss still uses history.
	const writers, batches = 8, 10
	var refill sync.WaitGroup
	refillErrors := make(chan error, writers)
	refillRows := make(map[store.Row]bool)
	for writer := range writers {
		rows := make([]store.Row, batches)
		payloads := make([][]byte, batches)
		for i := range rows {
			rows[i] = store.Row{TS: eventEpoch.Add(time.Hour), Line: fmt.Sprintf("refill %d/%d", writer, i)}
			refillRows[rows[i]] = true
			payloads[i] = encodePackedJourneyBatch(rows[i : i+1])
		}
		refill.Go(func() {
			for _, payload := range payloads {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/ingest", bytes.NewReader(payload)))
				if w.Code != http.StatusNoContent || w.Body.Len() != 0 {
					refillErrors <- fmt.Errorf("refill ingest: HTTP %d %q", w.Code, w.Body)
					return
				}
			}
		})
	}
	refill.Wait()
	close(refillErrors)
	for err := range refillErrors {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	read(second)
	read(second)
	read(padding)
	blocked, stopBlocked := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stopBlocked()
	if n, err := s.NextBatch(blocked, dst[:]); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("evicted replay returned %d rows, %v while history captures were held", n, err)
	}
	held.Release()
	final := eventTestRow(5, "/target")
	ingest(final)
	checkSearch(second, second, first, last, final)
	read(last)
	for range writers * batches {
		n, err := s.NextBatch(ctx, dst[:])
		requireCheckpointOK(t, err)
		if n != 1 || !refillRows[dst[0]] {
			t.Fatalf("refill delivered %d rows, unexpected or duplicate row %q", n, dst[0].Line)
		}
		delete(refillRows, dst[0])
		clear(dst[:])
	}
	read(final)
	drained, stopDrained := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stopDrained()
	if n, err := s.NextBatch(drained, dst[:]); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tail returned %d extra rows, %v after the last commit", n, err)
	}
	if remaining := owner.budget.Usage().InUse[resource]; remaining != 0 {
		t.Fatalf("replay left %d history captures", remaining)
	}
}
