//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestRequestSearchAcknowledgedAndRecovered(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	binary := filepath.Join(t.TempDir(), "bog")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	addr, client := startupTestAddress(t)
	t.Cleanup(client.http.CloseIdleConnections)
	dir := privateDataDir(t)
	start := func() *child {
		t.Helper()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "")
		boot, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, boot, client, p, addr.Port)
		return p
	}
	post := func(rows ...store.Row) {
		t.Helper()
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, rows)), http.StatusNoContent)
	}
	stamp := packedJourneyStart
	end := stamp.Add(3 * time.Second)
	old := store.Row{TS: stamp, Line: "service=api request_id=r-7 stage=old"}
	access := store.Row{TS: stamp.Add(2 * time.Second), Line: `edge.example.net - - [02/Jan/2026:00:00:02 +0000] "GET /v1?%73ervice=api&request_id=r%2D7 HTTP/1.1" 200 17`}
	late := store.Row{TS: access.TS, Line: "service=api request_id=r-7 stage=late café"}
	early := store.Row{TS: stamp.Add(time.Second), Line: "service=api request_id=r-7 stage=early"}
	excess := store.Row{TS: early.TS, Line: "service=a service=b service=c service=d service=e service=f service=g service=h service=api request_id=r-7"}
	p := start()
	post(old, access)
	checkpoint := func() checkpointStatus {
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, h, body)
	}
	waitPackedCondition(t, ctx, func() bool {
		status := checkpoint()
		return status.Rows == 2 && status.OrdinaryWALRetired
	})
	post(late, early, excess,
		store.Row{TS: early.TS, Line: "service=api request_id=r-70"},
		store.Row{TS: early.TS, Line: "service=worker request_id=r-7"},
		store.Row{TS: early.TS, Line: "service=api request_id=R-7"},
		store.Row{TS: end, Line: "service=api request_id=r-7 stage=end"})
	check := func() {
		t.Helper()
		q := url.Values{
			"start": {stamp.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)},
			"service": {"api"}, "request_id": {"r-7"}, "limit": {"10"},
		}
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query/requests?"+q.Encode(), "", http.StatusOK)
		if h.Get("Content-Type") != "application/x-ndjson" {
			t.Fatalf("Content-Type = %q", h.Get("Content-Type"))
		}
		want := []store.Row{old, early, excess, access, late}
		if got, err := store.Decode(body); err != nil || !slices.Equal(got, want) {
			t.Fatalf("trace = %v, %v, want %v", got, err, want)
		}
		q.Set("request_id", "missing")
		_, body = client.expectResponseContext(t, ctx, http.MethodGet, "/query/requests?"+q.Encode(), "", http.StatusOK)
		if len(body) != 0 {
			t.Fatalf("request miss returned %q", body)
		}
	}
	check()
	client.expectResponseContext(t, ctx, http.MethodPost, "/query", "", http.StatusMethodNotAllowed)
	client.expectResponseContext(t, ctx, http.MethodPost, "/query/requests", "", http.StatusMethodNotAllowed)
	if got := checkpoint().Rows; got != 2 {
		t.Fatalf("trace must see committed WAL rows while checkpoint remains at 2, got %d", got)
	}
	client.http.CloseIdleConnections()
	err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("expected SIGKILL exit, got %v", err)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("wrong crash exit: %v", exit)
	}
	p = start()
	check()
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
}

func TestRequestSearchCaptureThroughReplacement(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(cleanup))
	})
	row := func(ts time.Time, stage string) store.Row {
		return store.Row{TS: ts, Line: "service=api request_id=trace " + stage}
	}
	ts := packedJourneyStart
	old, tie, backfill := row(ts, "old"), row(ts, "tie"), row(ts.Add(-time.Second), "backfill")
	post := func(rows ...store.Row) {
		t.Helper()
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}
	post(old)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 1}))
	post(tie)
	held, err := s.OpenRequestSearch(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, held.Close()) })
	post(backfill)
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 3}))
	fresh, err := s.OpenRequestSearch(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, fresh.Close()) })
	req := httpapi.RequestSearch{Start: backfill.TS, End: ts.Add(time.Second), Limit: 10,
		Filter: ingest.RequestFilter{Service: "api", RequestID: "trace"}}
	check := func(c httpapi.RequestSearchCapture, want ...store.Row) {
		t.Helper()
		var got []store.Row
		work := store.NewQueryWork(ctx, 1<<20)
		requireCheckpointOK(t, c.Scan(ctx, req, 1024, work, func(row store.Row) error {
			got = append(got, row)
			return nil
		}))
		if !slices.Equal(got, want) {
			t.Fatalf("capture got %v, want %v", got, want)
		}
	}
	check(held, old, tie)
	check(fresh, backfill, old, tie)
	req.Limit = 1
	check(held, old) // The live row has the same timestamp and a higher ordinal.
	check(fresh, backfill)

	// Even with a later oversized row, the first fitting row is the prefix.
	post(row(ts, strings.Repeat("large", 1200)))
	oversized, err := s.OpenRequestSearch(ctx)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, oversized.Close()) })
	req.Start, req.Limit = ts, 10
	check(oversized, old, tie)
}

func TestRequestSearchLimitDuringIntake(t *testing.T) {
	ctx := t.Context()
	s, err := openRetained(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(cleanup))
	})
	const fields = "service=api request_id=trace "
	ts := packedJourneyStart
	early := store.Row{TS: ts, Line: fields + "retained earlier"}
	tied := store.Row{TS: ts.Add(time.Second), Line: fields + "retained tie"}
	post := func(rows ...store.Row) error {
		return s.Append(encodePackedJourneyBatch(rows), rows)
	}
	requireCheckpointOK(t, post(early, tied))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: 2}))
	// The frame starts before the checkpoint hits. Its time bounds cannot
	// prune this losing row, whose read alone would exceed the query budget.
	live := store.Row{TS: tied.TS, Line: fields + strings.Repeat("live tie ", 1024)}
	requireCheckpointOK(t, post(store.Row{TS: ts, Line: "unrelated earlier row"}, live))

	held, err := s.OpenRequestSearch(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, held.Close()) }()

	// Force exact fallback in a frame with multiple service values. The
	// matched row is a backfill, even though it arrived after the live tie.
	backfill := store.Row{TS: ts.Add(-time.Second), Line: fields + "service=a service=b service=c service=d service=e service=f service=g service=h"}
	done := make(chan error, 1)
	go func() {
		done <- post(store.Row{TS: tied.TS.Add(time.Second), Line: fields + "later"}, backfill)
	}()
	wait := sync.OnceValue(func() error { return <-done })
	defer func() { requireCheckpointOK(t, wait()) }()
	check := func(c httpapi.RequestSearchCapture, start time.Time, requestID string, want ...store.Row) {
		t.Helper()
		req := httpapi.RequestSearch{Start: start, End: ts.Add(3 * time.Second), Limit: 1,
			Filter: ingest.RequestFilter{Service: "api", RequestID: requestID}}
		var got []store.Row
		work := store.NewQueryWork(ctx, 4096)
		requireCheckpointOK(t, c.Scan(ctx, req, 1024, work, func(row store.Row) error {
			got = append(got, row)
			return nil
		}))
		if !slices.Equal(got, want) {
			t.Fatalf("request %s from %v got %v, want %v", requestID, start, got, want)
		}
	}
	check(held, backfill.TS, "trace", early)
	check(held, tied.TS, "trace", tied)
	check(held, backfill.TS, "absent")
	requireCheckpointOK(t, wait())
	fresh, err := s.OpenRequestSearch(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, fresh.Close()) }()
	check(fresh, backfill.TS, "trace", backfill)
	check(fresh, ts, "trace", early)
	check(fresh, tied.TS, "trace", tied)
	check(fresh, backfill.TS, "absent")
	check(held, backfill.TS, "trace", early)
}

func TestRequestSearchAcrossVolumes(t *testing.T) {
	ctx := t.Context()
	a, b := privateDataDir(t), privateDataDir(t)
	before := store.Row{TS: packedJourneyStart, Line: "service=api request_id=id original"}
	after := store.Row{TS: before.TS, Line: "service=api request_id=id additional"}
	backfill := store.Row{TS: before.TS.Add(-time.Second), Line: "service=api request_id=id backfill"}
	original, err := openRetained(a)
	requireCheckpointOK(t, err)
	err = original.Append(encodeCheckpointBatch(t, []store.Row{before}), []store.Row{before})
	requireCheckpointOK(t, errors.Join(err, closeStartupStorage(original)))

	pair, err := openExpandedStorage(ctx, a, b, nil)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, pair.close(ctx)) }()
	later := []store.Row{after, backfill}
	requireCheckpointOK(t, pair.active.Append(encodeCheckpointBatch(t, later), later))
	capture, err := pair.source.OpenRequestSearch(ctx)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, capture.Close()) }()
	req := httpapi.RequestSearch{Start: backfill.TS, End: before.TS.Add(time.Second), Limit: 10,
		Filter: ingest.RequestFilter{Service: "api", RequestID: "id"}}
	var got []store.Row
	requireCheckpointOK(t, capture.Scan(ctx, req, 1024, store.NewQueryWork(ctx, 1<<20), func(row store.Row) error {
		got = append(got, row)
		return nil
	}))
	if want := []store.Row{backfill, before, after}; !slices.Equal(got, want) {
		t.Fatalf("paired trace = %v, want %v", got, want)
	}
	req.Start, req.Limit = before.TS, 1
	got = nil
	requireCheckpointOK(t, capture.Scan(ctx, req, 1024, store.NewQueryWork(ctx, 1<<20), func(row store.Row) error {
		got = append(got, row)
		return nil
	}))
	if want := []store.Row{before}; !slices.Equal(got, want) {
		t.Fatalf("paired trace at equal timestamps = %v, want %v", got, want)
	}
}

func TestRequestSearchDuringCheckpointSelection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	dir := privateDataDir(t)
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, boundedShutdown(s.close)) })

	ts := packedJourneyStart
	rows := []store.Row{{TS: ts, Line: "service=api request_id=id committed"}}
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	gate := s.wal.BeginReplacement()
	compacted := make(chan error, 1)
	go func() { compacted <- s.compact(ctx, compactionJob{cutoff: 1}) }()
	defer func() {
		if gate != nil {
			gate.Close()
		}
		select {
		case err := <-compacted:
			requireCheckpointOK(t, err)
		case <-ctx.Done():
			t.Error(ctx.Err())
		}
	}()
	waitPackedCondition(t, ctx, func() bool {
		names, err := filepath.Glob(filepath.Join(dir, "bog-checkpoint-*"))
		requireCheckpointOK(t, err)
		return len(names) == 1
	})

	// The replacement cannot select while its WAL writer gate is held.
	// Search still acquires the current generation and acknowledged tail.
	query := func() (err error) {
		c, err := s.OpenRequestSearch(ctx)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, c.Close()) }()
		req := httpapi.RequestSearch{Start: ts, End: ts.Add(time.Second), Limit: 1,
			Filter: ingest.RequestFilter{Service: "api", RequestID: "id"}}
		var got []store.Row
		if err := c.Scan(ctx, req, 1024, store.NewQueryWork(ctx, 4096), func(row store.Row) error {
			got = append(got, row)
			return nil
		}); err != nil {
			return err
		}
		if !slices.Equal(got, rows) {
			return fmt.Errorf("trace during selection = %v, want %v", got, rows)
		}
		return nil
	}
	queried := make(chan error, 1)
	go func() { queried <- query() }()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case err := <-queried:
		requireCheckpointOK(t, err)
	case <-timer.C:
		gate.Close()
		gate = nil
		t.Fatal("query waited for checkpoint selection")
	}
	gate.Close()
	gate = nil
}
