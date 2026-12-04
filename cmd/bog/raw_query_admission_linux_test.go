package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/store"
)

type rawQueryPreflightSource struct {
	*retained
	publish func()
}

func (s rawQueryPreflightSource) PageScanBytes(req httpapi.PageRequest) uint64 {
	bound := s.retained.PageScanBytes(req)
	s.publish()
	return bound
}

func TestRawQueryScanReservationAcrossArchivePublication(t *testing.T) {
	for _, tc := range []struct {
		name string
		grow bool
	}{
		{name: "grow for pinned successor", grow: true},
		{name: "reject when pinned successor exceeds pool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openRawLiteralTestStorage(t)
			ctx := t.Context()
			start, end := packedJourneyStart, packedJourneyStart.Add(time.Millisecond)
			first := store.Row{TS: start, Line: " original "}
			late := store.Row{TS: start, Line: " 雪\t0007 " + strings.Repeat("tail ", 1000)}
			appendRows := func(rows []store.Row, cutoff uint64) {
				t.Helper()
				requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
				requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: cutoff}))
			}
			appendRows([]store.Row{first}, 1)

			req := httpapi.PageRequest{Filter: httpapi.PageFilter{Start: start, End: end}, Limit: 3}
			initial := s.PageScanBytes(req)
			limits := httpapi.DefaultQueryResourceLimits()
			if !tc.grow {
				limits.ScanBytes = initial
			}
			var published bool
			source := rawQueryPreflightSource{s, func() {
				if published {
					t.Fatal("unexpected second scan reservation")
				}
				published = true
				appendRows([]store.Row{late, late}, 3)
				if bound := s.PageScanBytes(req); bound <= initial {
					t.Fatalf("successor bound %d did not grow beyond %d", bound, initial)
				}
			}}
			a := httpapi.NewWithPageSourceAndQueryResources(source, s, httpapi.DefaultQueryMaxResponseBytes,
				1, httpapi.DefaultQueryWorkBudget, limits)
			t.Cleanup(func() {
				drain, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				requireCheckpointOK(t, a.Close(drain))
			})

			params := url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "limit": {"3"}}
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, "/query?"+params.Encode(), nil))
			if !published {
				t.Fatal("query did not reserve scan bytes")
			}
			if tc.grow {
				rows, err := store.Decode(out.Body.Bytes())
				requireCheckpointOK(t, err)
				if out.Code != http.StatusOK || !slices.Equal(rows, []store.Row{first, late, late}) {
					t.Fatalf("HTTP %d, got %d rows, want exact ordered successor", out.Code, len(rows))
				}
			} else if out.Code != http.StatusServiceUnavailable || out.Body.String() != "query scan capacity exhausted\n" {
				t.Fatalf("HTTP %d %q, want clean scan refusal", out.Code, out.Body.String())
			}
			if out.Header().Get("Bog-Next-Cursor") != "" || len(s.views) != 0 ||
				s.budget.Usage().InUse[checkpoint.LiveCaptures] != 0 {
				t.Fatal("ordinary query leaked its capture")
			}
		})
	}
}

func TestRawQueryScanReservationWhenBackfillEntersRange(t *testing.T) {
	s := openRawLiteralTestStorage(t)
	ctx := t.Context()
	start, end := packedJourneyStart, packedJourneyStart.Add(time.Microsecond)
	appendRow := func(row store.Row) {
		t.Helper()
		rows := []store.Row{row}
		requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	// Keep a large frame in the WAL outside the requested range, then
	// publish a matching frame after HTTP has reserved its scan bytes.
	appendRow(store.Row{TS: end, Line: strings.Repeat("outside ", 10000)})
	row := store.Row{TS: start, Line: strings.Repeat("backfill ", 10000)}
	req := httpapi.PageRequest{Limit: 2, Filter: httpapi.PageFilter{Start: start, End: end}}
	initial := s.PageScanBytes(req)
	var appended bool
	source := rawQueryPreflightSource{s, func() {
		if appended {
			t.Fatal("unexpected second scan reservation")
		}
		appended = true
		appendRow(row)
		if bound := s.PageScanBytes(req); bound <= initial {
			t.Fatalf("matching frame bound = %d, want more than disjoint bound %d", bound, initial)
		}
	}}
	a := httpapi.NewWithPageSourceAndQueryResources(source, s, httpapi.DefaultQueryMaxResponseBytes,
		1, httpapi.DefaultQueryWorkBudget, httpapi.DefaultQueryResourceLimits())
	t.Cleanup(func() {
		drain, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		requireCheckpointOK(t, a.Close(drain))
	})
	params := url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "limit": {"2"}}
	out := httptest.NewRecorder()
	a.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, "/query?"+params.Encode(), nil))
	if out.Code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", out.Code, out.Body.String())
	}
	rows, err := store.Decode(out.Body.Bytes())
	requireCheckpointOK(t, err)
	if !appended || !slices.Equal(rows, []store.Row{row}) || len(s.views) != 0 {
		t.Fatalf("got %d rows and %d outstanding views, want the exact backfill row", len(rows), len(s.views))
	}
}
