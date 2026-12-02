//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestSelectiveEventsDuringCheckpointAndIntake(t *testing.T) {
	s, h := eventServer(t, t.TempDir(), 8<<20)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	rows := make([]store.Row, 1600)
	for i := range rows {
		rows[i] = store.Row{
			TS:   eventEpoch.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("Jan 2 00:00:00 ssh sshd[%d]: Accepted password for u%016x from 192.0.2.23 port 2222 ssh2", i, i),
		}
	}
	requireCheckpointOK(t, s.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))

	target := rows[200]
	user := fmt.Sprintf("u%016x", 200)
	start, end := target.TS, target.TS.Add(time.Millisecond)
	params := url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}}
	rawPath := "/query?" + params.Encode()
	params.Set("class_uid", "3002")
	params.Set("status_id", "1")
	eventPath := "/events?" + params.Encode()
	check := func(t *testing.T) {
		t.Helper()
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventPath+"&user.name="+user), target)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventPath+"&user.name=U"+user[1:]))
	}
	check(t) // The target is still in the committed suffix.

	req := httpapi.EventRequest{Start: start, End: end, Filter: ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: user, Status: ingest.Success},
	}}
	held, err := s.OpenEventsWithScanReservation(ctx, req, nil, func(uint64) error { return nil })
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, held.Close()) }()

	appendRows := []store.Row{{TS: rows[len(rows)-1].TS.Add(time.Second), Line: "concurrent intake"}}
	payload := encodeCheckpointBatch(t, appendRows)
	appended, queried, compacted := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	workers.Go(func() {
		for range 12 {
			if err := s.AppendContext(ctx, payload, appendRows); err != nil {
				appended <- err
				return
			}
		}
		appended <- nil
	})
	workers.Go(func() {
		for range 12 {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, rawPath, nil))
			dec := json.NewDecoder(w.Body)
			var got store.Row
			err := dec.Decode(&got)
			if w.Code != http.StatusOK || err != nil || got != target {
				queried <- fmt.Errorf("concurrent raw read = %d %+v, %v", w.Code, got, err)
				return
			}
			if err := dec.Decode(&got); !errors.Is(err, io.EOF) {
				queried <- fmt.Errorf("concurrent raw read had an extra row or invalid framing: %v", err)
				return
			}
		}
		queried <- nil
	})
	workers.Go(func() {
		compacted <- s.compact(ctx, compactionJob{cutoff: uint64(len(rows))})
	})
	for range 12 {
		check(t)
	}
	requireCheckpointOK(t, <-compacted)
	requireCheckpointOK(t, <-appended)
	requireCheckpointOK(t, <-queried)
	if s.current.PackedRows != uint64(len(rows)) {
		t.Fatalf("expected packed cutover, got %d packed rows", s.current.PackedRows)
	}
	check(t)

	var got []store.Row
	requireCheckpointOK(t, held.Scan(ctx, req, store.NewQueryWork(ctx, 8<<20), func(row httpapi.EventRow) error {
		if !req.Filter.Matches(row.Event) {
			return fmt.Errorf("held suffix projection = %+v", row.Event)
		}
		got = append(got, row.Raw)
		return nil
	}))
	if !slices.Equal(got, []store.Row{target}) {
		t.Fatalf("held suffix returned %v, want %v", got, target)
	}
}
