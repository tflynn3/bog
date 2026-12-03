package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestRawLiteralWarmHTTPQueriesDuringIntake(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s := openRawLiteralTestStorage(t)
	api := httpapi.NewWithPageSourceAndQueryResources(s, s, httpapi.DefaultQueryMaxResponseBytes,
		httpapi.DefaultQueryConcurrency, httpapi.DefaultQueryWorkBudget, httpapi.DefaultQueryResourceLimits())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, api.Close(ctx))
	})
	start := packedJourneyStart
	tie, end := start.Add(time.Second), start.Add(2*time.Second)
	const hit, miss = "rid=α0001", "rid=α0002"
	retainedRow := store.Row{TS: tie, Line: " retained " + hit + " "}
	other := store.Row{TS: tie, Line: "RID=α0002"}
	seed := []store.Row{retainedRow, other}
	requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, seed), seed))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(seed))}))

	query := func(literal string, rows ...store.Row) {
		t.Helper()
		params := url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "limit": {"10"}}
		if literal != "" {
			params.Set("contains", literal)
		}
		out := httptest.NewRecorder()
		api.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, "/query?"+params.Encode(), nil))
		if want := encodeCheckpointBatch(t, rows); out.Code != http.StatusOK || !bytes.Equal(out.Body.Bytes(), want) {
			t.Fatalf("GET %s = %d %q, want 200 %q", literal, out.Code, out.Body.Bytes(), want)
		}
	}
	withPostInFlight := func(rows []store.Row, check func()) {
		t.Helper()
		var group sync.WaitGroup
		body, send := io.Pipe()
		defer group.Wait()
		defer func() { requireCheckpointOK(t, errors.Join(send.Close(), body.Close())) }()
		post := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ingest", body)
		out := httptest.NewRecorder()
		payload := encodeCheckpointBatch(t, rows)
		read := make(chan error, 1)
		finished := make(chan struct{})
		group.Go(func() {
			defer close(finished)
			api.ServeHTTP(out, post)
		})
		group.Go(func() {
			_, err := send.Write(payload)
			read <- err
		})
		select {
		case err := <-read:
			requireCheckpointOK(t, err)
		case <-finished:
			t.Fatalf("POST completed before the body was read: %d %s", out.Code, out.Body)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		// Ingest has read the bytes and is waiting for EOF before it can
		// commit. The queries use the durable boundary during this POST.
		check()
		requireCheckpointOK(t, send.Close())
		select {
		case <-finished:
			if out.Code != http.StatusNoContent {
				t.Fatalf("POST = %d %s, want 204", out.Code, out.Body)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	query(hit, retainedRow)
	query(miss)
	query("", retainedRow, other)
	// Leave a large frame at the exclusive upper bound so the time-only
	// reads exercise whole-frame selection as well as the warm row cache.
	outside := store.Row{TS: end, Line: hit + " " + miss + strings.Repeat(" outside", 9<<10)}
	withPostInFlight([]store.Row{outside}, func() {
		query(hit, retainedRow)
		query(miss)
		query("", retainedRow, other)
	})
	early := store.Row{TS: start, Line: hit + " backfill"}
	duplicate := store.Row{TS: tie, Line: " \"" + hit + "\" tail "}
	newMatch := store.Row{TS: tie, Line: "dispatch " + miss}
	withPostInFlight([]store.Row{duplicate, early, newMatch, duplicate}, func() {
		query(hit, retainedRow)
		query(miss)
		query("", retainedRow, other)
	})
	withPostInFlight([]store.Row{outside}, func() {
		query(hit, early, retainedRow, duplicate, duplicate)
		query(miss, newMatch)
		query("", early, retainedRow, other, duplicate, newMatch, duplicate)
	})
	if got := s.checkpointStatus().Rows; got != uint64(len(seed)) {
		t.Fatalf("checkpoint contains %d rows, want %d", got, len(seed))
	}
}

func openRawLiteralTestStorage(t *testing.T) *retained {
	t.Helper()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	return s
}

func TestRawLiteralCachePinnedGenerationAndLiveSuffix(t *testing.T) {
	for _, tc := range []struct{ name, literal string }{
		{name: "literal", literal: "café"},
		{name: "time only"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testRawCachePinnedGenerationAndLiveSuffix(t, tc.literal)
		})
	}
}

func testRawCachePinnedGenerationAndLiveSuffix(t *testing.T, literal string) {
	t.Helper()
	ctx := t.Context()
	s := openRawLiteralTestStorage(t)
	start := packedJourneyStart
	empty, err := s.pin(ctx)
	requireCheckpointOK(t, err)
	var emptyCache rawLiteralCache
	q := history.Query{Start: start, End: start.Add(time.Second)}
	err = empty.scanPageHistory(ctx, q, func(checkpoint.BlockRow) error {
		return errors.New("empty generation returned a row")
	}, nil, &emptyCache)
	requireCheckpointOK(t, errors.Join(err, empty.close()))
	if len(emptyCache.entries) != 0 || len(emptyCache.filling) != 0 {
		t.Fatal("empty generation populated the retained cache")
	}
	tie := start.Add(time.Second)
	end := start.Add(2 * time.Second)
	original := store.Row{TS: tie, Line: " café \"request\" "}
	appendRows := func(rows ...store.Row) {
		t.Helper()
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	other := store.Row{TS: tie, Line: " CAFÉ "}
	appendRows(original, original, other, store.Row{TS: end, Line: "café outside"})
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 4}))

	filter := httpapi.PageFilter{Start: start, End: end, Contains: literal}
	req := httpapi.PageRequest{Filter: filter, Limit: 10}
	budget := uint64(1 << 20)
	get := func(request httpapi.PageRequest) httpapi.PageResult {
		t.Helper()
		page, err := s.Page(ctx, request, store.NewQueryWork(ctx, budget))
		requireCheckpointOK(t, err)
		if request.Capture == "" && page.Capture == "" {
			t.Fatal("page lost its capture")
		}
		if request.Capture == "" && !request.Snapshot {
			requireCheckpointOK(t, s.Release(page.Capture))
		}
		return page
	}
	check := func(page httpapi.PageResult, more bool, rows ...httpapi.PageRow) {
		t.Helper()
		if !slices.Equal(page.Rows, rows) || page.More != more {
			t.Fatalf("page = %+v (more=%t), want %+v (more=%t)", page.Rows, page.More, rows, more)
		}
	}
	positioned := func(row store.Row, n uint64) httpapi.PageRow {
		return httpapi.PageRow{Row: row, Position: pagePosition(row.TS, n)}
	}
	wantRetained := []httpapi.PageRow{positioned(original, 0), positioned(original, 1)}
	if literal == "" {
		wantRetained = append(wantRetained, positioned(other, 2))
	}
	// With no suffix, this budget rejects a cold scan and accepts a complete
	// warm scan of the same window. The page budget is independent of the key.
	budget = 2 + 2*uint64(len(wantRetained))
	cold, err := s.Page(ctx, req, store.NewQueryWork(ctx, budget))
	if cold.Capture != "" {
		requireCheckpointOK(t, s.Release(cold.Capture))
	}
	if !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("cold page returned %v, want work exhaustion", err)
	}
	if len(s.rawLiterals.entries) != 0 {
		t.Fatal("failed cold scan populated the cache")
	}
	budget = 1 << 20
	req.Limit = len(wantRetained)
	check(get(req), false, wantRetained...)
	req.Limit = 10
	miss := req
	miss.Filter.Contains = "Café"
	check(get(miss), false)
	if len(s.rawLiterals.entries) != 2 {
		t.Fatalf("warm hit and miss created %d entries", len(s.rawLiterals.entries))
	}
	// A warm page pays for acquire, lookup, and visiting and emitting its
	// matches. These budgets cannot read the retained originals from disk.
	budget = 2 + 2*uint64(len(wantRetained))
	check(get(req), false, wantRetained...)
	budget = 2
	check(get(miss), false)
	budget = 1 << 20

	snapshot := req
	snapshot.Snapshot = true
	held := get(snapshot)
	snapshot.Capture = held.Capture
	t.Cleanup(func() { requireCheckpointOK(t, s.Release(held.Capture)) })
	check(held, false, wantRetained...)

	late := store.Row{TS: tie, Line: "tail café"}
	backfill := store.Row{TS: start, Line: "café backfill"}
	appendRows(late, backfill, late, store.Row{TS: end, Line: "café also outside"})
	// Different timezone spellings identify the same normalized bounds.
	req.Filter.Start = req.Filter.Start.In(time.FixedZone("offset", -3600))
	req.Filter.End = req.Filter.End.In(time.FixedZone("offset", 3600))
	req.Limit = 2
	check(get(req), true, positioned(backfill, 5), wantRetained[0])
	if len(s.rawLiterals.entries) != 2 {
		t.Fatal("equivalent time bounds created a separate cache entry")
	}
	req.Limit = 10
	want := append([]httpapi.PageRow{positioned(backfill, 5)}, wantRetained...)
	want = append(want, positioned(late, 4), positioned(late, 6))
	check(get(req), false, want...)
	check(get(snapshot), false, wantRetained...)
	window := req
	window.Filter.End = tie
	check(get(window), false, positioned(backfill, 5))

	// Fresh ordinary captures keep merging the same exact prefix while the
	// writer acknowledges additional frames at the exclusive upper bound.
	outside := []store.Row{{TS: end, Line: "café outside during intake"}}
	payload := encodeCheckpointBatch(t, outside)
	var writer sync.WaitGroup
	var appendErr error
	writer.Go(func() {
		for range 16 {
			if appendErr = s.AppendContext(ctx, payload, outside); appendErr != nil {
				return
			}
		}
	})
	t.Cleanup(writer.Wait)
	for range 16 {
		check(get(req), false, want...)
		check(get(window), false, positioned(backfill, 5))
	}
	writer.Wait()
	requireCheckpointOK(t, appendErr)

	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 8}))
	check(get(req), false, want...)
	check(get(snapshot), false, wantRetained...)
	if len(s.rawLiterals.entries) != 4 {
		t.Fatal("replacement did not fill under a new generation identity")
	}
}

func TestRawLiteralCacheFillRequiresCompleteScan(t *testing.T) {
	ctx := t.Context()
	s := openRawLiteralTestStorage(t)
	start := packedJourneyStart
	rows := make([]store.Row, rawLiteralMaxEntryRows+2)
	for i := range rows {
		rows[i] = store.Row{TS: start, Line: "common"}
	}
	rows[0].Line += " one"
	rows[1].Line = "oversized " + strings.Repeat("x", rawLiteralMaxEntryBytes)
	requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
	view, err := s.pin(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, view.close()) })

	failed := errors.New("test visitor failure")
	for _, tc := range []struct {
		name, literal string
		visitErr      error
		cancelOnMatch bool
		budget        uint64
		wantErr       error
		wantEntries   int
	}{
		{name: "hit", literal: "one", wantEntries: 1},
		{name: "miss", literal: "absent", wantEntries: 1},
		{name: "lookahead", literal: "one", visitErr: io.EOF, wantErr: io.EOF},
		{name: "time-only lookahead", visitErr: io.EOF, wantErr: io.EOF},
		{name: "time-only over capacity"},
		{name: "visitor failed", literal: "one", visitErr: failed, wantErr: failed},
		{name: "canceled", literal: "one", cancelOnMatch: true, wantErr: context.Canceled},
		{name: "work exhausted", literal: "one", budget: 1, wantErr: store.ErrQueryWorkExhausted},
		{name: "too many rows", literal: "common"},
		{name: "too many bytes", literal: "oversized"},
		{name: "long literal", literal: strings.Repeat("x", rawLiteralMaxKeyBytes+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			var cache rawLiteralCache
			var work *store.QueryWork
			if tc.budget != 0 {
				work = store.NewQueryWork(ctx, tc.budget)
			}
			q := history.Query{Start: start, End: start.Add(time.Second), Contains: tc.literal}
			err := view.scanPageHistory(ctx, q, func(checkpoint.BlockRow) error {
				if tc.cancelOnMatch {
					cancel()
				}
				return tc.visitErr
			}, work, &cache)
			if !errors.Is(err, tc.wantErr) || len(cache.entries) != tc.wantEntries || len(cache.filling) != 0 {
				t.Fatalf("scan returned %v, cache has %d entries and %d fills", err, len(cache.entries), len(cache.filling))
			}
		})
	}
}

func TestRawLiteralCacheAcrossArchivePublication(t *testing.T) {
	ctx := t.Context()
	s := openRawLiteralTestStorage(t)
	start := packedJourneyStart
	end := start.Add(time.Millisecond)
	first := store.Row{TS: start, Line: " original café\t "}
	outside := store.Row{TS: end, Line: "outside"}
	backfill := store.Row{TS: start, Line: " 雪\t0007 "}
	appendRows := func(rows ...store.Row) {
		t.Helper()
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	advance := func(cutoff uint64) {
		t.Helper()
		requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: cutoff}))
	}
	req := httpapi.PageRequest{Filter: httpapi.PageFilter{Start: start, End: end}, Limit: 10}
	page := func(req httpapi.PageRequest, budget uint64) (httpapi.PageResult, error) {
		t.Helper()
		result, err := s.Page(ctx, req, store.NewQueryWork(ctx, budget))
		if !req.Snapshot && req.Capture == "" && result.Capture != "" {
			requireCheckpointOK(t, s.Release(result.Capture))
		}
		return result, err
	}
	check := func(result httpapi.PageResult, err error, want ...httpapi.PageRow) {
		t.Helper()
		requireCheckpointOK(t, err)
		if result.More || !slices.Equal(result.Rows, want) {
			t.Fatalf("page = %+v, want %+v", result, want)
		}
	}

	appendRows(first)
	advance(1)
	wantFirst := httpapi.PageRow{Row: first, Position: pagePosition(start, 0)}
	warm, err := page(req, 1<<20)
	check(warm, err, wantFirst)
	snapshot := req
	snapshot.Snapshot = true
	pinned, err := page(snapshot, 1<<20)
	check(pinned, err, wantFirst)
	snapshot.Capture = pinned.Capture
	t.Cleanup(func() { requireCheckpointOK(t, s.Release(pinned.Capture)) })

	appendRows(outside)
	var publication sync.WaitGroup
	var publishErr error
	publication.Go(func() {
		publishErr = s.compact(ctx, compactionJob{cutoff: 2})
	})
	defer publication.Wait()
	// The low budget fits a warm cache hit and cannot read the retained
	// line from disk. It must keep working through disjoint publication.
	for range 16 {
		warm, err = page(req, 8)
		check(warm, err, wantFirst)
	}
	publication.Wait()
	requireCheckpointOK(t, publishErr)
	if got := s.checkpointStatus().ArchiveCount; got != 2 {
		t.Fatalf("expected two installed archives, got %d", got)
	}
	warm, err = page(req, 8)
	check(warm, err, wantFirst)
	replayed, err := page(snapshot, 1<<20)
	check(replayed, err, wantFirst)

	appendRows(backfill, backfill)
	before, err := page(req, 1<<20)
	want := []httpapi.PageRow{wantFirst,
		{Row: backfill, Position: pagePosition(start, 2)},
		{Row: backfill, Position: pagePosition(start, 3)},
	}
	check(before, err, want...)
	advance(4)
	if _, err = page(req, 8); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("overlapping publication reused old retained rows: %v", err)
	}
	after, err := page(req, 1<<20)
	check(after, err, want...)
	replayed, err = page(snapshot, 1<<20)
	check(replayed, err, wantFirst)
}

func TestRawLiteralCacheBounds(t *testing.T) {
	var cache rawLiteralCache
	storeEntry := func(key rawLiteralKey, size int) {
		t.Helper()
		if hit, fill := cache.lookup(key); hit != nil || !fill {
			t.Fatal("new key could not fill")
		}
		cache.finish(key, &rawLiteralEntry{key: key, size: size})
	}
	key := rawLiteralKey{literal: "keep"}
	storeEntry(key, rawLiteralEntryOverhead)
	for i := range rawLiteralMaxEntries {
		if hit, _ := cache.lookup(key); hit == nil {
			t.Fatal("recently used entry was evicted")
		}
		storeEntry(rawLiteralKey{literal: fmt.Sprint(i)}, rawLiteralEntryOverhead)
	}
	if len(cache.entries) != rawLiteralMaxEntries || cache.entries[rawLiteralKey{literal: "0"}] != nil {
		t.Fatal("entry limit did not evict the least recently used key")
	}

	for i := range rawLiteralMaxBytes / rawLiteralMaxEntryBytes {
		storeEntry(rawLiteralKey{literal: fmt.Sprintf("large-%d", i)}, rawLiteralMaxEntryBytes)
	}
	if cache.bytes != rawLiteralMaxBytes || len(cache.entries) != rawLiteralMaxBytes/rawLiteralMaxEntryBytes {
		t.Fatalf("cache has %d bytes and %d entries after filling its byte budget", cache.bytes, len(cache.entries))
	}

	const contenders = 10
	fills := make(chan rawLiteralKey, contenders)
	var group sync.WaitGroup
	for i := range contenders {
		group.Go(func() {
			key := rawLiteralKey{literal: fmt.Sprintf("concurrent-%d", i)}
			if _, fill := cache.lookup(key); fill {
				fills <- key
			}
		})
	}
	group.Wait()
	close(fills)
	if len(fills) != rawLiteralMaxFills {
		t.Fatalf("granted %d concurrent fills, want %d", len(fills), rawLiteralMaxFills)
	}
	cache.finish(<-fills, nil)
	for key := range fills {
		if _, fill := cache.lookup(key); fill {
			t.Fatal("granted a second fill for the same key")
		}
		cache.finish(key, nil)
	}
}

func TestPinReleaseMaintenanceWake(t *testing.T) {
	s := &retained{wake: make(chan struct{}, 1)}
	s.signalPinRelease()
	select {
	case <-s.wake:
		t.Fatal("unneeded maintenance wake")
	default:
	}
	s.mu.Lock()
	s.retired = append(s.retired, retiredGeneration{})
	s.mu.Unlock()
	s.signalPinRelease()
	select {
	case <-s.wake:
	default:
		t.Fatal("retired generation did not wake maintenance")
	}
}
