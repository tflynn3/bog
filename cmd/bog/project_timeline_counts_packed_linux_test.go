//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestSharedProjectTimelineCountsPackedBudget(t *testing.T) {
	const fixture = `{"projects":["alpha","beta","hidden"],"accounts":{
		"writer":{"password":"writer","grants":{"alpha":["send"],"beta":["send"],"hidden":["send"]}},
		"reader":{"password":"reader","grants":{"alpha":["search"],"beta":["search"]}}
	}}`
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	config := writeProjectFixture(t, fixture, 0600)
	address, client := startupTestAddress(t)
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	p := startChild(t, binary, dir, address.String(), "", "-project-config", config, "-query-work-budget=1000000")
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, startup, client, p, address.Port)

	ingestStart := time.Now()
	for _, project := range []string{"alpha", "beta"} {
		for first := 0; first < 20000; first += 1000 {
			rows := make([]store.Row, 1000)
			for i := range rows {
				rows[i] = packedCountRow(project, first+i)
			}
			ingestSharedTimelineRows(t, client, project, rows...)
		}
	}
	ingestSharedTimelineRows(t, client, "hidden", packedCountRow("alpha", 0))
	if elapsed := time.Since(ingestStart); elapsed > 25*time.Second {
		t.Fatalf("ingest took %v", elapsed)
	}
	waitForPackedCountRetirement(t, dir)
	if size := duAllocatedBytes(t, dir); size > 2<<20 {
		t.Fatalf("allocated %d bytes, want at most 2 MiB", size)
	} else {
		t.Logf("shared database allocated %d bytes after WAL retirement", size)
	}

	get := func(path string) string {
		t.Helper()
		return sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", http.StatusOK)
	}
	const query = sharedCountPath + "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:02:00Z&step=60&class_uid=3002&status_id=2"
	assertCountTable(t, get(query+"&group=project"), map[string][]int{"alpha": {5000, 5001}, "beta": {5001, 5000}})
	narrow := get(query + "&group=project&user.name=ana")
	assertCountTable(t, narrow, map[string][]int{"alpha": {1, 2}, "beta": {1, 1}})
	assertCountTable(t, get(query+"&group=status_id&user.name=ana"), map[string][]int{"2": {2, 3}})
	rows := sharedCountLineHTML.FindAllStringSubmatch(get(sharedCountCellLink(t, narrow, "2").RequestURI()), -1)
	alpha := packedCountRow("alpha", 10000)
	if len(rows) != 2 {
		t.Fatalf("drill-down returned %d lines, want both identical appends", len(rows))
	}
	for _, row := range rows {
		if row[1] != "alpha" || row[2] != alpha.TS.Format(time.RFC3339Nano) || html.UnescapeString(row[3]) != alpha.Line {
			t.Fatalf("incorrect original: %q", row[1:])
		}
	}
	beta := get("/projects/beta/events?start=2026-01-02T00:01:00Z&end=2026-01-02T00:02:00Z&class_uid=3002&status_id=2&user.name=ana")
	var event store.Row
	requireCheckpointOK(t, json.Unmarshal([]byte(beta), &event)) // Multiple NDJSON results fail Unmarshal.
	if event != packedCountRow("beta", 10000) {
		t.Fatalf("beta original = %+v", event)
	}
	sharedTimelineResponse(t, client, http.MethodGet, "/projects/hidden/events?class_uid=3002", "reader", "", http.StatusForbidden)
	checkCheckpointProcessMemory(t, p)
	p.stop(t)
}

func packedCountRow(project string, i int) store.Row {
	if project == "alpha" && i == 10001 {
		i = 10000
	}
	ts := projectDownloadRow(0, "").TS.Add(time.Duration(6*i) * time.Millisecond)
	out, user := "Accepted", fmt.Sprintf("ops%d", i%512)
	if i%2 == 0 {
		out = "Failed"
	}
	if i == 10000 || project == "alpha" && i == 0 || project == "beta" && i == 9999 {
		out, user = "Failed", "ana"
	}
	return store.Row{TS: ts, Line: fmt.Sprintf("Jan 2 %s %s sshd[%d]: %s password for %s from 10.1.%d.%d port %d ssh2",
		ts.Format("15:04:05"), project, 1000+i, out, user, i/256, i%256, 20000+(7919*i)%40000)}
}

func waitForPackedCountRetirement(t *testing.T, dir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for _, project := range []struct {
		id   string
		rows uint64
	}{{"alpha", 20000}, {"beta", 20000}, {"hidden", 1}} {
		member := filepath.Join(dir, projectDirectory, project.id)
		for {
			data, err := os.ReadFile(filepath.Join(member, wal.AuthorityName))
			var selector struct{ Payload wal.Authority }
			if err == nil {
				requireCheckpointOK(t, json.Unmarshal(data, &selector))
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			a := selector.Payload
			if a.NextOrdinal == project.rows && a.CommittedOrdinal == a.NextOrdinal && a.CommittedEnd == a.CoveredOffset {
				entries, err := os.ReadDir(member)
				requireCheckpointOK(t, err)
				retired := true
				for _, entry := range entries {
					name := entry.Name()
					if name == "bog.wal" || strings.HasPrefix(name, "bog.wal.tail-") && name != a.Tail {
						retired = false
						break
					}
				}
				if retired {
					break
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("quiet project %s did not retire its covered WAL: %+v", project.id, a)
			case <-tick.C:
			}
		}
	}
}

func TestPackedCountCaptureVisitsSidecarsAndCommittedSuffix(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	appendRows := func(rows ...store.Row) {
		t.Helper()
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	}
	dup := packedCountRow("alpha", 10000)
	for batch := range 2 {
		rows := make([]store.Row, 1200)
		for i := range rows {
			rows[i] = packedCountRow("alpha", batch*len(rows)+i)
			rows[i].TS = dup.TS.Add(time.Duration(i%3-1) * time.Nanosecond)
		}
		rows[1] = dup
		appendRows(rows...)
		requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64((batch + 1) * len(rows))}))
	}
	req := httpapi.EventRequest{Start: dup.TS, End: dup.TS.Add(time.Nanosecond), Limit: 1,
		Filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: 2}}}
	req.ScanBytes = s.EventScanBytes(req)
	appendRows(dup, dup, packedCountRow("beta", 10000))
	if c, err := s.OpenEvents(ctx, req, nil); !errors.Is(err, httpapi.ErrQueryScanCapacityExhausted) {
		if err == nil {
			requireCheckpointOK(t, c.Close())
		}
		t.Fatalf("stale reservation = %v", err)
	}
	req.ScanBytes = s.EventScanBytes(req)
	c, err := s.OpenEvents(ctx, req, nil)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, c.Close()) })
	view := c.(*eventCapture).view
	appendRows(dup) // A later commit cannot enter the pinned suffix.

	// Removing access to every packed raw segment makes any packed raw
	// load fail. The capture must still visit both retained duplicates.
	for _, segment := range selectedCheckpointManifest(t, s).Segments {
		name := filepath.Join(dir, segment.Name)
		requireCheckpointOK(t, os.Rename(name, name+".hidden"))
		t.Cleanup(func() { requireCheckpointOK(t, os.Rename(name+".hidden", name)) })
	}
	check := func(ts time.Time, event ingest.OCSFEvent) {
		t.Helper()
		if !ts.Equal(dup.TS) || !req.Filter.Matches(event) {
			t.Fatalf("unexpected match %s %+v", ts, event)
		}
	}
	sidecar := func(work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
		return view.reader.VisitProjectedEvents(ctx, req.Start, req.End, req.Filter, work, visit)
	}
	suffix := func(work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
		return view.scanProjectedTail(ctx, req, work, visit)
	}
	scan := func(work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
		return c.(httpapi.ProjectedEventCapture).ScanProjected(ctx, req, work, visit)
	}
	for _, tc := range []struct {
		name string
		fn   func(*store.QueryWork, func(time.Time, ingest.OCSFEvent) error) error
		want int
	}{{"sidecars", sidecar, 2}, {"suffix", suffix, 3}, {"combined", scan, 5}} {
		t.Run(tc.name, func(t *testing.T) {
			const allowance uint64 = 1_000_000
			work := store.NewQueryWork(ctx, allowance)
			got := 0
			requireCheckpointOK(t, tc.fn(work, func(ts time.Time, event ingest.OCSFEvent) error {
				check(ts, event)
				got++
				return nil
			}))
			if got != tc.want {
				t.Fatalf("visited %d rows, want %d", got, tc.want)
			}
			used := allowance
			for n := uint64(1 << 19); n > 0; n >>= 1 {
				if err := work.Charge(n); err == nil {
					used -= n
				} else if !errors.Is(err, store.ErrQueryWorkExhausted) {
					t.Fatal(err)
				}
			}
			t.Logf("used %d work units for %d matches", used, got)
			stop := errors.New("stop at first match")
			if err := tc.fn(nil, func(time.Time, ingest.OCSFEvent) error { return stop }); !errors.Is(err, stop) {
				t.Fatalf("visitor error = %v", err)
			}
			if err := tc.fn(store.NewQueryWork(ctx, 0), func(time.Time, ingest.OCSFEvent) error {
				t.Fatal("exhausted work visited an event")
				return nil
			}); !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("work error = %v", err)
			}
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	visits := 0
	if err := c.(httpapi.ProjectedEventCapture).ScanProjected(canceled, req, nil, func(time.Time, ingest.OCSFEvent) error {
		visits++
		cancel()
		return nil
	}); !errors.Is(err, context.Canceled) || visits != 1 {
		t.Fatalf("canceled scan visited %d rows and returned %v", visits, err)
	}
}

func TestPackedCountCapturePinsMappingAcrossActivation(t *testing.T) {
	ctx := t.Context()
	storage, err := openProjectStorage(ctx, privateDataDir(t), []string{"alpha"})
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, boundedShutdown(storage.close)) })
	project := storage.projects[0]
	setMapping := func(status int) {
		t.Helper()
		requireCheckpointOK(t, project.mapping.StartMappingBuild(ctx, runtimeMappingCandidate(t, status)))
		waitForRuntimeMapping(t, func() httpapi.MappingBuildState {
			s, err := project.mapping.MappingStatus(ctx)
			requireCheckpointOK(t, err)
			return s.State
		}, httpapi.MappingReady)
	}
	appendRows := func(user string, n int) {
		t.Helper()
		rows := make([]store.Row, n)
		for i := range rows {
			rows[i] = store.Row{TS: eventEpoch, Line: fmt.Sprintf("LOGIN %s %d", user, i)}
		}
		requireCheckpointOK(t, project.AppendContext(ctx, encodeCheckpointBatch(t, rows), rows))
	}
	setMapping(1)
	appendRows("ana", 32)
	requireCheckpointOK(t, project.active.compact(ctx, compactionJob{cutoff: 32}))
	appendRows("ana", 2)
	appendRows("other", 1)
	req := httpapi.EventRequest{
		Start: eventEpoch, End: eventEpoch.Add(time.Nanosecond),
		Filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana"}},
	}
	open := func() httpapi.ProjectedEventCapture {
		t.Helper()
		req.ScanBytes = project.active.EventScanBytes(req)
		capture, err := project.active.OpenEvents(ctx, req, nil)
		requireCheckpointOK(t, err)
		t.Cleanup(func() { requireCheckpointOK(t, capture.Close()) })
		return capture.(httpapi.ProjectedEventCapture)
	}
	old := open()
	setMapping(2)
	appendRows("ana", 1)
	current := open()
	for _, tc := range []struct {
		name          string
		capture       httpapi.ProjectedEventCapture
		status, count int
	}{{"predecessor", old, 1, 34}, {"active", current, 2, 35}} {
		t.Run(tc.name, func(t *testing.T) {
			for _, status := range []int{1, 2} {
				filtered := req
				filtered.Filter.Status = status
				got := 0
				err := tc.capture.ScanProjected(ctx, filtered, store.NewQueryWork(ctx, 100000), func(ts time.Time, event ingest.OCSFEvent) error {
					if ts != eventEpoch || !filtered.Filter.Matches(event) {
						t.Fatalf("unexpected projected row at %s: %+v", ts, event)
					}
					got++
					return nil
				})
				requireCheckpointOK(t, err)
				want := 0
				if status == tc.status {
					want = tc.count
				}
				if got != want {
					t.Errorf("status %d visited %d rows, want %d", status, got, want)
				}
			}
		})
	}
}
