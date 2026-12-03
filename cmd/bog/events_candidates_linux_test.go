package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestEventCaptureSkipsIdleMaintenanceWake(t *testing.T) {
	s, h := eventServer(t, t.TempDir(), 8<<20)
	requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL))

	rejected := errors.New("scan reservation rejected")
	req := httpapi.EventRequest{Start: eventEpoch, End: eventEpoch.Add(time.Second), Limit: 1}
	capture, err := s.OpenEventsWithScanReservation(t.Context(), req, nil, func(uint64) error { return rejected })
	if capture != nil || !errors.Is(err, rejected) {
		t.Fatalf("rejected reservation returned capture %v and error %v", capture, err)
	}
	select {
	case <-s.wake:
		t.Fatal("event capture release woke idle maintenance")
	default:
	}
}

func TestEventCaptureWakesRetiredOwners(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		paired, retireActive, retireOriginal bool
	}{
		{name: "standalone", retireActive: true},
		{name: "active only", paired: true, retireActive: true},
		{name: "original only", paired: true, retireOriginal: true},
		{name: "both owners", paired: true, retireActive: true, retireOriginal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			seed := func() *retained {
				s, h := eventServer(t, t.TempDir(), 8<<20)
				w := eventRequest(t, h, http.MethodPost, "/ingest", eventTestRow(0, "/target"))
				if w.Code != http.StatusNoContent {
					t.Fatalf("ingest = %d %q", w.Code, w.Body)
				}
				return s
			}
			ctx := t.Context()
			active := seed()
			var source httpapi.EventSourceScanReservation = active
			owners := []*retained{active}
			retire := []bool{tc.retireActive}
			if tc.paired {
				original := seed()
				source = &volumeSource{original: original, active: active, cutoff: 1}
				owners = append(owners, original)
				retire = append(retire, tc.retireOriginal)
			}
			req := httpapi.EventRequest{Start: eventEpoch, End: eventEpoch.Add(time.Second), Limit: 2}
			capture, err := source.OpenEventsWithScanReservation(ctx, req, nil, func(uint64) error { return nil })
			requireCheckpointOK(t, err)
			defer func() {
				if capture != nil {
					requireCheckpointOK(t, capture.Close())
				}
			}()

			for i, owner := range owners {
				if !retire[i] {
					continue
				}
				requireCheckpointOK(t, owner.compact(ctx, compactionJob{cutoff: 1}))
				requireCheckpointOK(t, owner.reclaim(ctx))
				if len(owner.retired) != 1 || drained(owner.retired[0].generation.Drained) || drained(owner.retired[0].tail.Drained) {
					t.Fatalf("owner %d predecessor lost its generation or tail pin", i)
				}
			}
			for i, owner := range owners {
				select {
				case <-owner.wake:
					t.Fatalf("owner %d woke before event capture release", i)
				default:
				}
			}
			err = capture.Close()
			capture = nil
			requireCheckpointOK(t, err)

			for i, owner := range owners {
				select {
				case <-owner.wake:
					if !retire[i] {
						t.Fatalf("owner %d woke without a retired generation", i)
					}
				default:
					if retire[i] {
						t.Fatalf("owner %d did not wake after event capture release", i)
					}
				}
				requireCheckpointOK(t, owner.reclaim(ctx))
				if len(owner.retired) != 0 {
					t.Fatalf("owner %d still has %d retired generations", i, len(owner.retired))
				}
			}
		})
	}
}

func TestEventCandidatesMergeBackdatedCommit(t *testing.T) {
	s, h := eventServer(t, t.TempDir(), 8<<20)
	at := eventEpoch.Add(10 * time.Second)
	end := at.Add(time.Second)
	event := func(ts time.Time, command string, serial int) store.Row {
		return store.Row{TS: ts, Line: fmt.Sprintf("type=USER_CMD msg=audit(9.1:%d): auid=42 msg='cmd=%q addr=2001:0DB8:0::7 res=success'", serial, command)}
	}
	old, backdated, duplicate := event(at, "stat /café", 1), event(at, "stat /café", 2), event(at, "stat /café", 3)
	seed := []store.Row{event(at.Add(-time.Nanosecond), "stat /café", 4), event(at, "stat /Café", 5), old, event(end, "stat /café", 6)}
	for i := range 1100 {
		seed = append(seed, store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("type=USER_CMD cmd=\"id\" auid=42 addr=192.0.%d.%d res=success", i/256, i%256)})
	}
	post := func(rows ...store.Row) {
		t.Helper()
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
	}
	post(seed...)
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(seed))}))
	post(event(at.Add(time.Minute), "id", 7))
	filter := ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity, Status: ingest.Success},
		ActorUID:    "42", CommandLine: "stat /café", SourceIP: "2001:db8::7",
	}
	exactFilter := filter
	exactFilter.SourceIP = ""
	req := httpapi.EventRequest{Start: at, End: end, Filter: exactFilter, Limit: 2}
	req.ScanBytes = s.EventScanBytes(req)
	held, err := s.OpenEvents(t.Context(), req, nil)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, held.Close()) }()

	post(event(at, "id", 8), backdated, duplicate)
	const query = "/events?start=2026-01-02T00:00:10Z&end=2026-01-02T00:00:11Z&limit=2" +
		"&class_uid=1007&status_id=1&actor.user.uid=42&process.cmd_line=stat+%2Fcaf%C3%A9"
	requireEvents(t, eventRequest(t, h, http.MethodGet, query), old, backdated)
	requireEvents(t, eventRequest(t, h, http.MethodGet, query+"&activity_id=1"), old, backdated)
	requireEvents(t, eventRequest(t, h, http.MethodGet, query+"&src_endpoint.ip=2001:DB8:0::7"), old, backdated)
	requireEvents(t, eventRequest(t, h, http.MethodGet, query+"&src_endpoint.ip=2001:db8::8"))

	var seen []store.Row
	err = held.Scan(t.Context(), req, store.NewQueryWork(t.Context(), 8<<20), func(got httpapi.EventRow) error {
		if !filter.Matches(got.Event) {
			t.Errorf("held projection %+v did not match", got.Event)
		}
		seen = append(seen, got.Raw)
		return nil
	})
	if err != nil || !slices.Equal(seen, []store.Row{old}) {
		t.Fatalf("held result = %+v, %v", seen, err)
	}
}

func TestEventCandidatesRebuildPreviousCompactFormat(t *testing.T) {
	dir := t.TempDir()
	target := store.Row{TS: eventEpoch.Add(time.Second),
		Line: "Jan 2 00:00:01 edge sshd[17]: Accepted publickey for Ana from 192.0.2.17 port 22 ssh2"}
	t.Run("publish", func(t *testing.T) {
		s, h := eventServer(t, dir, 8<<20)
		rows := []store.Row{target}
		for i := range 1050 {
			rows = append(rows, store.Row{TS: target.TS, Line: fmt.Sprintf("type=ADD_USER id=%d addr=192.0.2.17 res=success", i)})
		}
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
		requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(rows))}))
	})
	files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
	if err != nil || len(files) != 1 {
		t.Fatalf("compact sidecars = %v, %v", files, err)
	}
	data, err := os.ReadFile(files[0])
	requireCheckpointOK(t, err)
	if !bytes.HasPrefix(data, []byte("BOGPROJ5")) {
		t.Fatalf("expected dense projection format, got %q", data[:8])
	}
	old := bytes.Clone(data)
	copy(old, "BOGPROJ4")
	sum := sha256.Sum256(old[:len(old)-sha256.Size])
	copy(old[len(old)-sha256.Size:], sum[:])
	requireCheckpointOK(t, os.WriteFile(files[0], old, 0600))

	_, h := eventServer(t, dir, 8<<20)
	const lookup = "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z" +
		"&class_uid=3002&user.name=Ana&status_id=1&limit=4"
	requireEvents(t, eventRequest(t, h, http.MethodGet, lookup), target)
	rebuilt, err := os.ReadFile(files[0])
	requireCheckpointOK(t, err)
	if !bytes.Equal(data, rebuilt) {
		t.Fatal("the verified raw segment did not reproduce the exact range sidecar")
	}
}

func TestWarmExactEventRechecksPackedSegment(t *testing.T) {
	dir := t.TempDir()
	s, h := eventServer(t, dir, 8<<20)
	rows := make([]store.Row, 1200)
	for i := range rows {
		rows[i] = store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf(`type=USER_CMD msg=audit(1767312000.000:%d): auid=%d msg='cmd="stat /srv/%d" addr=10.0.%d.%d res=success'`, i, i, i, i/256, i%256)}
	}
	if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
		t.Fatalf("ingest = %d %q", w.Code, w.Body)
	}
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(rows))}))
	manifest := selectedCheckpointManifest(t, s)
	if len(manifest.Segments) != 1 || s.current.PackedRows != uint64(len(rows)) {
		t.Fatalf("expected one packed segment, got %d segments and %d packed rows", len(manifest.Segments), s.current.PackedRows)
	}
	const lookup = "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:02Z" +
		"&class_uid=1007&process.cmd_line=stat+%2Fsrv%2F513&limit=4"
	t.Run("warm", func(t *testing.T) {
		for worker := range 2 {
			t.Run(fmt.Sprint(worker), func(t *testing.T) {
				t.Parallel()
				for range 2 {
					requireEvents(t, eventRequest(t, h, http.MethodGet, lookup), rows[513])
				}
			})
		}
	})
	name := filepath.Join(dir, manifest.Segments[0].Name)
	requireCheckpointOK(t, os.Rename(name, name+".hidden"))
	defer func() { requireCheckpointOK(t, os.Rename(name+".hidden", name)) }()
	if w := eventRequest(t, h, http.MethodGet, lookup); w.Code != http.StatusInternalServerError {
		t.Fatalf("lookup with missing segment = %d %q", w.Code, w.Body)
	}
}

func TestExactUserWindowAcrossPackedCutover(t *testing.T) {
	s, h := eventServer(t, t.TempDir(), 8<<20)
	stamp := func(i int) time.Time { return eventEpoch.Add(time.Duration(i) * time.Millisecond) }
	row := func(i int, user string, pid int) store.Row {
		return store.Row{TS: stamp(i), Line: fmt.Sprintf(
			"Jan 2 00:00:00 edge sshd[%d]: Accepted password for %s from 192.0.2.23 port 2222 ssh2", pid, user)}
	}
	seed := make([]store.Row, 1400)
	for i := range seed {
		seed[i] = row(i, fmt.Sprintf("u%016x", i), i)
	}
	old := row(99, "Alice", 1)
	seed[98], seed[99], seed[100] = row(99, "alice", 1), old, row(100, "Alice", 2)
	// Leave a time tie across projection pages in a long posting range.
	for i := 500; i < 530; i++ {
		seed[i] = row(515, "Alice", i)
	}
	post := func(rows ...store.Row) {
		t.Helper()
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
	}
	query := func(start, end int, user string, rows ...store.Row) {
		t.Helper()
		q := url.Values{
			"start": {stamp(start).Format(time.RFC3339Nano)}, "end": {stamp(end).Format(time.RFC3339Nano)},
			"class_uid": {"3002"}, "user.name": {user},
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, "/events?"+q.Encode()), rows...)
	}
	post(seed...)
	query(99, 100, "Alice", old)
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(seed))}))
	if s.current.PackedRows != uint64(len(seed)) {
		t.Fatalf("expected all seed rows packed, got %d", s.current.PackedRows)
	}
	newer := row(99, "Alice", 3)
	post(newer, newer, row(100, "Alice", 4))
	query(99, 100, "Alice", old, newer, newer)
	query(99, 100, "alice", seed[98])
	query(99, 100, "ALICE")
	query(515, 516, "Alice", seed[500:530]...)
}

func TestLimitedEventMatchesReuseValidatedValues(t *testing.T) {
	for _, tc := range []struct {
		name            string
		limit           int
		retained        bool
		command         string
		loads, projects int
	}{
		{"short WAL row", 4, false, "stat /café", 1, 0},
		{"short retained projection", 4, true, "stat /café", 1, 1},
		{"oversized WAL row", 4, false, strings.Repeat("x", 300), 2, 0},
		{"oversized retained projection", 4, true, strings.Repeat("x", 300), 1, 2},
		{"bulk WAL row", 500, false, "id", 1, 0},
		{"bulk retained projection", 500, true, "id", 1, 1},
		{"bulk retained at text bound", 500, true, strings.Repeat("x", eventMatchTextBytes-len("2001:db8::7")), 1, 1},
		{"bulk retained past text bound", 500, true, strings.Repeat("x", eventMatchTextBytes-len("2001:db8::7")+1), 1, 2},
		{"bulk oversized WAL row", 500, false, strings.Repeat("x", 300), 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			row := store.Row{TS: eventEpoch, Line: fmt.Sprintf("type=USER_CMD cmd=%q addr=2001:0DB8::7 res=success", tc.command)}
			filter := ingest.OCSFFilter{
				EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity, Status: ingest.Success},
				CommandLine: tc.command, SourceIP: "2001:db8::7",
			}
			req := httpapi.EventRequest{Start: row.TS, End: row.TS.Add(time.Second), Filter: filter, Limit: tc.limit}
			var loads, projects int
			key := filter.IndexKey()
			run := ingest.EventRun{
				Count: 1,
				ReadPosting: func(int) (ingest.Posting, error) {
					return ingest.Posting{Key: key, Seconds: row.TS.Unix()}, nil
				},
				Load: func(ingest.Posting, *store.QueryWork) (store.Row, error) {
					loads++
					return row, nil
				},
			}
			if tc.retained {
				run.Project = func(ingest.Posting, *store.QueryWork) (ingest.OCSFEvent, error) {
					projects++
					event, ok := ingest.ProjectEvent(row.Line)
					if !ok {
						return ingest.OCSFEvent{}, fmt.Errorf("could not project %q", row.Line)
					}
					return event, nil
				}
			}
			ctx := t.Context()
			work := store.NewQueryWork(ctx, 1<<20)
			cursor, err := run.Candidates(ctx, key, req.Start, req.End, work)
			requireCheckpointOK(t, err)
			matches := eventMatches{items: make(eventMatchHeap, 0, req.Limit)}
			requireCheckpointOK(t, matches.collect(ctx, req, work, cursor, &retainedView{}))
			if len(matches.items) != 1 {
				t.Fatalf("collect kept %d matches", len(matches.items))
			}
			delivered := 0
			requireCheckpointOK(t, matches.items.deliver(ctx, filter, work, func(match httpapi.EventRow) error {
				delivered++
				if match.Raw != row || !filter.Matches(match.Event) {
					return fmt.Errorf("unexpected match %+v", match)
				}
				return nil
			}))
			if delivered != 1 || loads != tc.loads || projects != tc.projects {
				t.Fatalf("delivered %d matches with %d loads and %d projections, want 1 match, %d loads and %d projections",
					delivered, loads, projects, tc.loads, tc.projects)
			}
		})
	}
}

func TestBulkEventCandidatesMergePackedAndWAL(t *testing.T) {
	for _, tc := range []struct {
		name    string
		repeats int
	}{
		{"inline projections", 160},
		{"shared projection text", 1200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkBulkEventCandidatesMergePackedAndWAL(t, strings.Repeat("é", tc.repeats))
		})
	}
}

func checkBulkEventCandidatesMergePackedAndWAL(t *testing.T, longCommand string) {
	t.Helper()
	s, h := eventServer(t, t.TempDir(), 8<<20)
	row := func(ms, id int, command string) store.Row {
		return store.Row{
			TS: eventEpoch.Add(time.Duration(ms) * time.Millisecond),
			Line: fmt.Sprintf("type=USER_CMD msg=audit(9.1:%d): auid=42 cmd=%q addr=2001:0DB8::7 res=success",
				id, command),
		}
	}
	post := func(rows []store.Row) {
		t.Helper()
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
	}
	seed := make([]store.Row, 1400)
	for i := range seed {
		ms := i
		if i > 491 {
			ms += 508
		}
		seed[i] = row(ms, i, "id")
	}
	seed[101].Line = strings.Replace(seed[101].Line, "auid=42", "auid=57", 1)
	seed[400] = row(400, 400, longCommand)
	post(seed)
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(seed))}))
	if s.current.PackedRows == 0 {
		t.Fatal("expected a packed checkpoint")
	}

	duplicate := row(100, 1400, "stat /café")
	otherActor := row(100, 1401, "stat /café")
	otherActor.Line = strings.Replace(otherActor.Line, "auid=42", "auid=57", 1)
	live := []store.Row{otherActor, duplicate, duplicate, row(100, 1402, longCommand)}
	for i := range 520 {
		live = append(live, row(700, 1403+i, "id"))
	}
	post(live)

	// The WAL fills the heap first. Earlier retained rows replace its
	// latest entries, including around equal timestamps and oversized values.
	want := append(slices.Clone(seed[1:101]), seed[102:492]...)
	want = append(want, live[1:]...)
	slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	const query = "/events?start=2026-01-02T00:00:00.001Z&end=2026-01-02T00:00:01Z" +
		"&class_uid=1007&actor.user.uid=42&status_id=1&limit=500"
	for i := range 2 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			requireEvents(t, eventRequest(t, h, http.MethodGet, query), want[:500]...)
		})
	}
}
