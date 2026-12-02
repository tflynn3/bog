package main

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	ctx := t.Context()
	s := openRawLiteralTestStorage(t)
	start := packedJourneyStart
	tie := start.Add(time.Second)
	end := start.Add(2 * time.Second)
	original := store.Row{TS: tie, Line: " café \"request\" "}
	appendRows := func(rows ...store.Row) {
		t.Helper()
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	appendRows(original, original, store.Row{TS: tie, Line: " CAFÉ "}, store.Row{TS: end, Line: "café outside"})
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 4}))

	filter := httpapi.PageFilter{Start: start, End: end, Contains: "café"}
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
	check(get(req), false, wantRetained...)
	miss := req
	miss.Filter.Contains = "Café"
	check(get(miss), false)
	if len(s.rawLiterals.entries) != 2 {
		t.Fatalf("warm hit and miss created %d entries", len(s.rawLiterals.entries))
	}
	// A warm page pays for acquire, lookup, and visiting and emitting its
	// matches. These budgets cannot read the retained originals from disk.
	budget = 6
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
	want := []httpapi.PageRow{positioned(backfill, 5), wantRetained[0], wantRetained[1], positioned(late, 4), positioned(late, 6)}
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
