package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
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

func TestRawPagesAcrossRemotePlacement(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "archive-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "archive-secret")
	t.Setenv("AWS_SESSION_TOKEN", "archive-token")
	t.Setenv("AWS_REGION", "us-east-1")
	objects := &archiveObjectServer{t: t, objects: make(map[string][]byte)}
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	dir := privateDataDir(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	open := func(disableOCSF bool) (*retained, http.Handler, func()) {
		t.Helper()
		cfg := config{
			dir: dir, archiveURL: server.URL + "/logs/test", ocsfDisabled: disableOCSF,
			maxResponseBytes: httpapi.DefaultQueryMaxResponseBytes, queryConcurrency: httpapi.DefaultQueryConcurrency,
			queryWorkBudget: defaultRetainedQueryWork,
		}
		storage, err := openServingStorage(ctx, cfg, nil)
		requireCheckpointOK(t, err)
		s := storage.active
		closeStorage := func() error {
			drain, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			return s.close(drain)
		}
		probe, err := s.root.Open(".")
		if err != nil {
			t.Fatal(errors.Join(err, closeStorage()))
		}
		handler, api := newStorageHandler(ctx, cfg, storage, probe, false)
		shut := sync.OnceFunc(func() {
			drain, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			if err := errors.Join(api.Close(drain), probe.Close(), closeStorage()); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(shut)
		return s, handler, shut
	}
	s, handler, shut := open(false)
	start := packedJourneyStart
	cutoff := start.Add(time.Second)
	end := cutoff.Add(time.Second)
	ssh := store.Row{TS: start, Line: "Jan 2 00:00:00 edge sshd[42]: Accepted password for reader from 192.0.2.8 port 2222 ssh2"}
	audit := store.Row{TS: start, Line: `type=USER_CMD cmd="stat /srv/reader" auid=1000 addr=192.0.2.8 res=success`}
	failed := store.Row{TS: cutoff, Line: strings.Replace(ssh.Line, "Accepted", "Failed", 1)}
	excluded := store.Row{TS: end, Line: "reader outside range"}
	cold := []store.Row{ssh, ssh, audit}
	ordered := append(slices.Clone(cold), ssh, failed)
	requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, cold), cold))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(cold))}))

	bounds := url.Values{
		"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)},
	}
	raw := func(method string, params url.Values, status int, body []byte) string {
		t.Helper()
		w := eventRequest(t, handler, method, "/query?"+params.Encode())
		if w.Code != status || !bytes.Equal(w.Body.Bytes(), body) {
			t.Fatalf("%s %s = %d %q, want %d %q", method, params.Encode(), w.Code, w.Body.Bytes(), status, body)
		}
		return w.Header().Get("Bog-Next-Cursor")
	}
	query := url.Values{"start": bounds["start"], "end": bounds["end"], "contains": {"reader"}}
	raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, cold))
	query.Set("contains", "absent reader")
	raw(http.MethodGet, query, http.StatusOK, nil)
	s.rawLiterals.mu.Lock()
	cached := len(s.rawLiterals.entries)
	s.rawLiterals.mu.Unlock()
	if cached != 2 {
		t.Fatalf("local hit and miss produced %d cache entries", cached)
	}
	query.Set("contains", "reader")
	query.Set("limit", "1")
	query.Set("page", "1")
	held := raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, cold[:1]))
	if held == "" {
		t.Fatal("missing local cursor")
	}
	query.Del("page")
	query.Del("limit")

	offload := "/archive/offload?before=" + url.QueryEscape(cutoff.Format(time.RFC3339Nano))
	w := eventRequest(t, handler, http.MethodPost, offload)
	if w.Code != http.StatusOK || w.Body.String() != "{\"new_rows\":3,\"archived_rows\":3}\n" {
		t.Fatalf("offload = %d %q", w.Code, w.Body.Bytes())
	}
	late := []store.Row{ssh, failed, excluded}
	requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, late), late))
	raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, ordered))
	raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, ordered))
	objects.mu.Lock()
	objects.corrupt = true
	objects.mu.Unlock()
	if next := raw(http.MethodGet, query, http.StatusServiceUnavailable, []byte("archive unavailable\n")); next != "" {
		t.Fatal("failed verification returned a cursor")
	}
	query.Set("start", cutoff.Format(time.RFC3339Nano))
	raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, []store.Row{failed}))
	query.Set("start", start.Format(time.RFC3339Nano))
	query.Set("cursor", held)
	for range 2 {
		if next := raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, cold[1:])); next != "" {
			t.Fatal("held local capture included a later append")
		}
	}
	raw(http.MethodDelete, query, http.StatusNoContent, nil)
	query.Del("cursor")
	objects.mu.Lock()
	objects.corrupt = false
	objects.mu.Unlock()
	shut()

	for _, disabled := range []bool{false, true} {
		_, handler, shut = open(disabled)
		query.Set("limit", "1")
		query.Set("page", "1")
		for i, row := range ordered {
			if i > 0 && query.Get("cursor") == "" {
				t.Fatalf("cursor walk stopped before row %d", i)
			}
			next := raw(http.MethodGet, query, http.StatusOK, encodeCheckpointBatch(t, []store.Row{row}))
			query.Del("page")
			query.Set("cursor", next)
		}
		if query.Get("cursor") != "" {
			t.Fatal("terminal page produced a cursor")
		}
		query.Del("cursor")
		query.Del("limit")
		events := "/events?class_uid=3002&user.name=reader&status_id="
		for _, tc := range []struct {
			status string
			rows   []store.Row
		}{{"1", []store.Row{ssh, ssh, ssh}}, {"2", []store.Row{failed}}} {
			w := eventRequest(t, handler, http.MethodGet, events+tc.status+"&"+bounds.Encode())
			if disabled {
				if w.Code != http.StatusForbidden {
					t.Fatalf("disabled events = %d %q", w.Code, w.Body.Bytes())
				}
			} else {
				requireEvents(t, w, tc.rows...)
			}
		}
		if !disabled {
			process := "/events?class_uid=1007&process.cmd_line=" + url.QueryEscape("stat /srv/reader")
			requireEvents(t, eventRequest(t, handler, http.MethodGet, process+"&"+bounds.Encode()), audit)
		}
		shut()
	}
}
