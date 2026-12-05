package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/store"
)

type recentQueryCutoverSource struct {
	*retained
	page func(context.Context, httpapi.PageRequest, *store.QueryWork) (httpapi.PageResult, error)
}

func (s recentQueryCutoverSource) Page(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	return s.page(ctx, req, work)
}

func TestRecentRawPageAcrossCheckpointSelection(t *testing.T) {
	s := openRawLiteralTestStorage(t)
	ctx := t.Context()
	stamp := packedJourneyStart
	old := store.Row{TS: stamp, Line: "  雪 \"first\"\t"}
	tie := store.Row{TS: stamp, Line: "next\\line"}
	outside := store.Row{TS: stamp.Add(time.Microsecond), Line: "outside"}
	later := store.Row{TS: stamp, Line: "later commit " + strings.Repeat("雪\\\t", 16<<10)}
	appendRows := func(rows ...store.Row) {
		t.Helper()
		batch, err := store.DecodeOwnedValidatedBatch(encodeCheckpointBatch(t, rows))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.AppendValidatedContext(ctx, batch))
	}
	appendRows(old, tie, outside)

	s.mu.Lock()
	predecessor, err := s.pinLocked(ctx)
	s.mu.Unlock()
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, predecessor.close()) }()

	req := httpapi.PageRequest{Filter: httpapi.PageFilter{Start: stamp, End: outside.TS}, Limit: 4}
	page := func() httpapi.PageResult {
		t.Helper()
		result, err := s.Page(ctx, req, store.NewQueryWork(ctx, httpapi.DefaultQueryWorkBudget))
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, s.Release(result.Capture))
		return result
	}
	check := func(result httpapi.PageResult, want ...store.Row) {
		t.Helper()
		var got []store.Row
		ordinals := []uint64{0, 1, 3}
		for i, row := range result.Rows {
			got = append(got, row.Row)
			if i >= len(ordinals) {
				t.Fatalf("unexpected position %q", row.Position)
			}
			expected := httpapi.PagePosition(stamp.Format(time.RFC3339Nano) + "/" + strconv.FormatUint(ordinals[i], 10))
			if row.Position != expected {
				t.Errorf("position %d = %q, want %q", i, row.Position, expected)
			}
		}
		if result.More || !slices.Equal(got, want) {
			t.Fatalf("page = %q (more=%v), want %q", got, result.More, want)
		}
	}
	check(page(), old, tie)

	initial := s.PageScanBytes(req)
	grown, published := false, false
	source := recentQueryCutoverSource{s, func(ctx context.Context, r httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
		if published || r.ScanBytes != initial || r.GrowScan == nil {
			t.Fatalf("expected one admitted page with %d scan bytes, got %d", initial, r.ScanBytes)
		}
		published = true

		grow := r.GrowScan
		r.GrowScan = func(need uint64) error {
			if grown || need <= initial {
				t.Fatalf("unexpected scan growth from %d to %d", initial, need)
			}
			grown = true
			return grow(need)
		}
		result, err := s.pageWithNewCapture(ctx, r, work, func(ctx context.Context) (*retainedView, error) {
			staleTail, authority, err := s.capturePageTail(ctx)
			requireCheckpointOK(t, err)
			defer func() { requireCheckpointOK(t, staleTail.Release()) }()
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 3}))
			appendRows(later)

			// Finish pinning the admitted page against the successor.
			return s.pinRawPageTail(ctx, staleTail, authority)
		})
		requireCheckpointOK(t, err)
		expected := httpapi.PagePosition(stamp.Format(time.RFC3339Nano) + "/3")
		if len(result.Rows) != 3 || result.Rows[2].Position != expected {
			t.Fatalf("cross-cutover page has %d rows, want three rows ending at %q", len(result.Rows), expected)
		}
		return result, nil
	}}
	api := httpapi.NewWithPageSourceAndQueryResources(source, s, httpapi.DefaultQueryMaxResponseBytes,
		1, httpapi.DefaultQueryWorkBudget, httpapi.DefaultQueryResourceLimits())
	t.Cleanup(func() {
		drain, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		requireCheckpointOK(t, api.Close(drain))
	})
	params := url.Values{"start": {stamp.Format(time.RFC3339Nano)}, "end": {outside.TS.Format(time.RFC3339Nano)}, "limit": {"4"}}
	out := httptest.NewRecorder()
	api.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, "/query?"+params.Encode(), nil))
	if out.Code != http.StatusOK || !published || !grown {
		t.Fatalf("HTTP %d, published=%t, grew scan reservation=%t", out.Code, published, grown)
	}
	rows, err := store.Decode(out.Body.Bytes())
	requireCheckpointOK(t, err)
	if !slices.Equal(rows, []store.Row{old, tie, later}) {
		t.Fatalf("HTTP returned %d rows, want three exact rows in append order", len(rows))
	}
	if len(s.views) != 0 || s.budget.Usage().InUse[checkpoint.LiveCaptures] != 1 {
		t.Fatal("ordinary page leaked a capture")
	}

	check(page(), old, tie, later)
	pinned, err := predecessor.localPage(ctx, req, nil, store.NewQueryWork(ctx, httpapi.DefaultQueryWorkBudget))
	requireCheckpointOK(t, err)
	check(pinned, old, tie)
}
