package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

type rawPageCall struct {
	after httpapi.PagePosition
	limit int
}

type recordingRawPageSource struct {
	*retained
	calls   []rawPageCall
	shortAt httpapi.PagePosition // Limit these source scans to one row.
	short   bool
}

func (s *recordingRawPageSource) Page(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	if req.Snapshot {
		s.calls = append(s.calls, rawPageCall{req.After, req.Limit})
		if s.short && (req.After == "" || req.After == s.shortAt) {
			req.Limit = 1
		}
	}
	return s.retained.Page(ctx, req, work)
}

func TestRawPagesCertifyOpeningAcrossCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name         string
		openingLimit int
		short        bool
		rowCut       bool
	}{
		{name: "opening scan proves exhaustion", openingLimit: 10},
		{name: "read ahead through a byte cut", openingLimit: 2},
		{name: "read ahead through a row cut", openingLimit: 2, rowCut: true},
		{name: "short scans fill through a byte cut", openingLimit: 10, short: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s := openRawLiteralTestStorage(t)
			start := packedJourneyStart
			tie := start.Add(2 * time.Nanosecond)
			end := start.Add(time.Millisecond)
			const literal = "café marker"
			head := store.Row{TS: start, Line: "  " + literal + strings.Repeat(" x", 106) + "\t"}
			duplicate := store.Row{TS: tie, Line: literal + " \"dup\" "}
			tail := store.Row{TS: tie, Line: literal + " \\ WAL"}
			late := store.Row{TS: start.Add(time.Nanosecond), Line: literal + " late"}
			outside := store.Row{TS: end, Line: literal + " outside"}
			backfill := store.Row{TS: start, Line: literal + " new"}
			appendRows := func(rows ...store.Row) {
				t.Helper()
				requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
			}
			appendRows(head, duplicate, duplicate, store.Row{TS: tie, Line: "CAFÉ marker"})
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 4}))
			appendRows(tail, outside, late)

			source := &recordingRawPageSource{retained: s, short: tc.short, shortAt: pagePosition(start, 0)}
			ordered := []store.Row{head, late, duplicate, duplicate, tail}
			cut := 1
			if tc.rowCut {
				cut = tc.openingLimit
			}
			firstBody := encodeCheckpointBatch(t, ordered[:cut])
			remainingBody := encodeCheckpointBatch(t, ordered[cut:])
			capBytes := max(len(firstBody), len(remainingBody))
			if tc.rowCut {
				capBytes = len(firstBody) + len(remainingBody)
			} else if capBytes >= len(firstBody)+len(encodeCheckpointBatch(t, []store.Row{late})) {
				t.Fatal("fixture does not force a byte cut after the opening row")
			}
			a := httpapi.NewWithPageSourceAndQueryResources(source, s, capBytes, 2,
				defaultRetainedQueryWork, httpapi.DefaultQueryResourceLimits())
			t.Cleanup(func() {
				drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				requireCheckpointOK(t, a.Close(drain))
			})
			params := url.Values{
				"start":    {start.Format(time.RFC3339Nano)},
				"end":      {end.Format(time.RFC3339Nano)},
				"contains": {literal},
				"limit":    {strconv.Itoa(tc.openingLimit)},
				"page":     {"1"},
			}
			request := func(method string, wantStatus int, want []byte) string {
				t.Helper()
				w := httptest.NewRecorder()
				a.ServeHTTP(w, httptest.NewRequestWithContext(ctx, method, "/query?"+params.Encode(), nil))
				if w.Code != wantStatus || !bytes.Equal(w.Body.Bytes(), want) {
					t.Fatalf("%s %s: status=%d, body=%q, want status=%d, body=%q", method, params.Encode(), w.Code, w.Body.Bytes(), wantStatus, want)
				}
				if wantStatus == http.StatusOK && w.Header().Get("Content-Length") != strconv.Itoa(len(want)) {
					t.Fatalf("incorrect Content-Length for %d bytes: %v", len(want), w.Header())
				}
				return w.Header().Get("Bog-Next-Cursor")
			}

			wantOpening := []rawPageCall{{limit: 1000}}
			wantResume := wantOpening
			if tc.short {
				wantResume = []rawPageCall{
					{after: source.shortAt, limit: tc.openingLimit - 1},
					{after: pagePosition(late.TS, 6), limit: 1000},
				}
				wantOpening = append(wantOpening, wantResume...)
			}
			token := request(http.MethodGet, http.StatusOK, firstBody)
			if token == "" || !slices.Equal(source.calls, wantOpening) {
				t.Fatalf("opening cursor present=%t, scans=%+v, want %+v", token != "", source.calls, wantOpening)
			}
			appendRows(backfill)
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 8}))
			requireCheckpointOK(t, s.reclaim(ctx))

			params.Del("page")
			params.Set("cursor", token)
			params.Set("limit", "1000")
			for range 2 {
				source.calls = nil
				if next := request(http.MethodGet, http.StatusOK, remainingBody); next != "" || !slices.Equal(source.calls, wantResume) {
					t.Fatalf("terminal cursor=%q, scans=%+v, want %+v", next, source.calls, wantResume)
				}
			}
			params.Set("contains", "CAFÉ marker")
			request(http.MethodGet, http.StatusBadRequest, []byte("invalid cursor\n"))
			params.Set("contains", literal)
			for range 2 {
				request(http.MethodDelete, http.StatusNoContent, nil)
			}
			request(http.MethodGet, http.StatusGone, []byte("query capture expired\n"))

			params.Del("cursor")
			params.Set("start", tie.Format(time.RFC3339Nano))
			request(http.MethodGet, http.StatusOK, encodeCheckpointBatch(t, []store.Row{duplicate, duplicate, tail}))
			params.Set("start", start.Format(time.RFC3339Nano))
			params.Set("contains", "marker new")
			request(http.MethodGet, http.StatusOK, encodeCheckpointBatch(t, []store.Row{backfill}))
			params.Set("contains", literal+" missing")
			request(http.MethodGet, http.StatusOK, nil)
			params.Set("page", "1")
			params.Set("limit", "1")
			for _, literal := range []string{"marker new", "marker missing"} {
				params.Set("contains", literal)
				var want []byte
				if literal == "marker new" {
					want = encodeCheckpointBatch(t, []store.Row{backfill})
				}
				source.calls = nil
				if next := request(http.MethodGet, http.StatusOK, want); next != "" || !slices.Equal(source.calls, wantOpening[:1]) {
					t.Fatalf("terminal opening %q: cursor=%q, scans=%+v, want %+v", literal, next, source.calls, wantOpening[:1])
				}
			}
		})
	}
}
