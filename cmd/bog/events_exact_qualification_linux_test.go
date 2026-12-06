package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/history"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestRetainedBulkEventWindow(t *testing.T) {
	s, h := eventServer(t, t.TempDir(), 8<<20)
	authRow := func(ms, id int) store.Row {
		return store.Row{
			TS: eventEpoch.Add(time.Duration(ms) * time.Millisecond),
			Line: fmt.Sprintf("Jan 2 00:00:00 edge sshd[%d]: Accepted password for u%d from 192.0.2.%d port 4242 ssh2",
				id+1, id, id%250+1),
		}
	}
	seed := make([]store.Row, 6400)
	for i := range seed {
		seed[i] = authRow(i/4, i)
		if i%2 != 0 {
			seed[i].Line = fmt.Sprintf("service=jobs request_id=%016x action=retry queue=%d duration_us=1234", i, i%64)
		}
	}
	post := func(rows []store.Row) {
		t.Helper()
		for batch := range slices.Chunk(rows, 500) {
			if w := eventRequest(t, h, http.MethodPost, "/ingest", batch...); w.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d %q", w.Code, w.Body)
			}
		}
	}
	post(seed)
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(seed))}))
	start, end := seed[120].TS, seed[1120].TS
	want := make([]store.Row, 0, 500)
	for i := 120; i < 1120; i += 2 {
		want = append(want, seed[i])
	}
	view, err := s.pin(t.Context())
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, view.closeOneShot(s)) })
	scratch := history.AcquireEventCandidateScratch()
	defer scratch.Release()
	work := store.NewQueryWork(t.Context(), 8<<20)
	var scanned []store.Row
	handled, err := view.reader.ScanProjectedClassWindow(t.Context(), start, end, ingest.Authentication, 500, work, scratch,
		func(raw store.Row, projected ingest.OCSFEvent) error {
			if event, ok := ingest.ProjectEvent(raw.Line); !ok || event != projected {
				return fmt.Errorf("projection differs from raw row %q", raw.Line)
			}
			scanned = append(scanned, raw)
			return nil
		})
	requireCheckpointOK(t, err)
	if !handled || !slices.Equal(scanned, want) {
		t.Fatalf("dense scan handled=%t, read %d rows, want %d ordered rows", handled, len(scanned), len(want))
	}
	target := "/events?" + url.Values{
		"class_uid": {"3002"}, "start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "limit": {"500"},
	}.Encode()
	requireEvents(t, eventRequest(t, h, http.MethodGet, target), want...)

	// Overlap retained timestamps with a committed backfill, including a
	// tie at start and an event at the exclusive end.
	backfill := authRow(30, 6400)
	post([]store.Row{backfill, authRow(280, 6401)})
	want = slices.Insert(want, 2, backfill)[:500]
	for _, name := range []string{"first reader", "second reader"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			requireEvents(t, eventRequest(t, h, http.MethodGet, target), want...)
		})
	}
}

func TestRetainedExactEventLookupAcrossCaptures(t *testing.T) {
	dir := t.TempDir()
	s, h := eventServer(t, dir, 8<<20)
	rows := exactEventRows(0, 4096)
	post := func(batch []store.Row) {
		t.Helper()
		if w := eventRequest(t, h, http.MethodPost, "/ingest", batch...); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
	}
	for batch := range slices.Chunk(rows, 512) {
		post(batch)
	}
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(rows))}))
	ssh, audit := rows[42], rows[43]
	tail := store.Row{TS: ssh.TS, Line: strings.Replace(ssh.Line, "sshd[42]", "sshd[9000]", 1)}
	post([]store.Row{tail})
	bounds := "&" + o3Bounds(eventEpoch, rows[len(rows)-1].TS.Add(time.Millisecond)).Encode()
	cases := []struct {
		query string
		want  []store.Row
	}{
		{"class_uid=3002&user.name=u42&status_id=1", []store.Row{ssh, tail}},
		{"class_uid=3002&src_endpoint.ip=2001%3ADB8%3A%3A2b&user.name=u42", []store.Row{ssh, tail}},
		{"class_uid=3002&user.name=u42&status_id=2", nil},
		{"class_uid=3002&user.name=U42", nil},
		{"class_uid=1007&process.cmd_line=echo+job43&actor.user.uid=1001", []store.Row{audit}},
		{"class_uid=1007&process.cmd_line=echo+job43&actor.user.uid=1002", nil},
		{"class_uid=1007&process.cmd_line=Echo+job43", nil},
	}
	read := func(t *testing.T, query string, want []store.Row) {
		t.Helper()
		requireEvents(t, eventRequest(t, h, http.MethodGet, "/events?limit=4&"+query+bounds), want...)
	}
	for _, tc := range cases {
		read(t, tc.query, tc.want)
	}
	t.Run("concurrent captures", func(t *testing.T) {
		for _, name := range []string{"first reader", "second reader"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				for range 3 {
					for _, tc := range cases {
						read(t, tc.query, tc.want)
					}
				}
			})
		}
	})

	key, ok := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "u42"}}).ExactFieldKey()
	if !ok {
		t.Fatal("expected an exact SSH key")
	}
	view, err := s.pin(t.Context())
	requireCheckpointOK(t, err)
	scratch := history.AcquireEventCandidateScratch()
	work := store.NewQueryWork(t.Context(), 3)
	err = view.reader.ExactFieldEventRuns(t.Context(), eventEpoch, tail.TS.Add(time.Millisecond), key, work, scratch,
		func(ingest.EventRun) error { return errors.New("lookup exceeded work without stopping") })
	scratch.Release()
	requireCheckpointOK(t, view.closeOneShot(s))
	if !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("warm lookup with insufficient work = %v", err)
	}

	reject := func(query string) {
		t.Helper()
		w := eventRequest(t, h, http.MethodGet, "/events?limit=4&"+query+bounds)
		if w.Code != http.StatusInternalServerError || w.Body.String() != "query failed\n" || w.Header().Get("Bog-Next-Cursor") != "" {
			t.Fatalf("changed file for %s = %d %q %v", query, w.Code, w.Body, w.Header())
		}
	}
	manifest := selectedCheckpointManifest(t, s)
	if len(manifest.Segments) != 1 {
		t.Fatalf("want one packed segment, got %d", len(manifest.Segments))
	}
	segment := filepath.Join(dir, manifest.Segments[0].Name)
	requireCheckpointOK(t, os.Truncate(segment, 0))
	reject(cases[0].query)
	reject(cases[1].query)
	// Field verification can reject the retained candidate before loading
	// its original. A changed sidecar must still fail that lookup.
	read(t, cases[2].query, nil)
	requireCheckpointOK(t, os.Truncate(segment+".events", 0))
	reject(cases[2].query)
}

func TestTailExactEventSeekAtSharedAddress(t *testing.T) {
	_, h := eventServer(t, t.TempDir(), 4096)
	rows := exactEventRows(0, 512)
	for i := range rows {
		rows[i].Line = strings.Replace(rows[i].Line, fmt.Sprintf("2001:0DB8::%x", i+1), "2001:db8::1", 1)
	}
	witness := rows[42]
	witness.Line = strings.Replace(witness.Line, "2001:db8::1", "2001:db8::2", 1)
	cmd := rows[43]
	cmd.Line = strings.Replace(cmd.Line, "2001:db8::1", "2001:db8::2", 1)
	rows = append(rows, witness, cmd)
	write := eventRequest(t, h, http.MethodPost, "/ingest", rows...)
	if write.Code != http.StatusNoContent || write.Body.Len() != 0 {
		t.Fatalf("ingest = %d %q", write.Code, write.Body)
	}
	for _, tc := range []struct {
		filter string
		want   []store.Row
	}{
		{"class_uid=3002&user.name=u42&status_id=1", []store.Row{rows[42]}},
		{"class_uid=3002&user.name=u42&status_id=2", nil},
		{"class_uid=1007&process.cmd_line=echo+job43&actor.user.uid=1001", []store.Row{rows[43]}},
		{"class_uid=1007&process.cmd_line=echo+job43&actor.user.uid=1002", nil},
		{"class_uid=1007&process.cmd_line=echo+job999", nil},
	} {
		t.Run(tc.filter, func(t *testing.T) {
			path := "/events?limit=4&" + tc.filter + "&src_endpoint.ip=2001%3Adb8%3A%3A1&" +
				o3Bounds(eventEpoch, eventEpoch.Add(time.Second)).Encode()
			requireEvents(t, eventRequest(t, h, http.MethodGet, path), tc.want...)
		})
	}
}

func TestExactEventLoghubIntakeTrace(t *testing.T) {
	if os.Getenv("BOG_O3_LOGHUB") == "" {
		t.Skip("set BOG_O3_LOGHUB to the frozen Loghub fixture")
	}
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	rows := readO3Loghub(t)
	_, objects := startLiveArchiveObjects(t)
	dir := privateDataDir(t)
	base := startTraceBackfillListener(t, dir, "-archive-url", objects.URL+"/logs/test")
	client := serviceClient{base: base, http: &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 8},
	}}
	t.Cleanup(client.http.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	intake, maxPOST := o3SeedProcess(t, ctx, nil, dir, client, rows, 1000)
	checkpointStarted := time.Now()
	o3Checkpoint(t, ctx, client, len(rows))
	t.Logf("intake %s, slowest POST %s, checkpoint %s after intake, %d rows",
		intake, maxPOST, time.Since(checkpointStarted), len(rows))
}

func TestExactEventHTTPQualification(t *testing.T) {
	baseline := os.Getenv("BOG_EXACT_EVENT_BASELINE")
	if baseline == "" {
		t.Skip("set BOG_EXACT_EVENT_BASELINE to the binary from 814789a1d1513ef059edf9dfbd12417124a1ed8c")
	}
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	candidate := os.Getenv("BOG_EXACT_EVENT_CANDIDATE")
	if candidate == "" {
		build, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		candidate = buildPackedBog(t, build, "../..")
		cancel()
	}

	t.Log("v8.0")
	old := qualifyExactEventHTTP(t, baseline)
	t.Log("candidate")
	got := qualifyExactEventHTTP(t, candidate)
	for _, name := range slices.Sorted(maps.Keys(old.samples)) {
		previous, current := eventP95(old.samples[name]), eventP95(got.samples[name])
		t.Logf("%s p95: candidate %v, v8.0 %v", name, current, previous)
		switch name {
		case "bulk":
			if current > max(time.Millisecond, previous*11/10) {
				t.Errorf("bulk p95 %v exceeds the limit with v8.0 at %v", current, previous)
			}
		default:
			limit := time.Millisecond
			if name[0] == '1' {
				limit = 10 * time.Millisecond
			}
			if current >= limit || current >= previous {
				t.Errorf("%s p95 %v must be below %v and v8.0's %v", name, current, limit, previous)
			}
		}
	}
	t.Logf("seed ACK time: candidate %v, v8.0 %v; allocated OCSF sidecars: candidate %d bytes, v8.0 %d bytes",
		got.seed, old.seed, got.sidecars, old.sidecars)
	if got.seed > old.seed*11/10 {
		t.Errorf("seed time %v exceeds 110%% of v8.0's %v", got.seed, old.seed)
	}
}

func eventP95(samples []time.Duration) time.Duration {
	slices.Sort(samples)
	return samples[int(math.Ceil(.95*float64(len(samples))))-1]
}

type exactEventRun struct {
	samples  map[string][]time.Duration
	seed     time.Duration
	sidecars int64
}

type exactEventTiming struct {
	start, end time.Time
}

func qualifyExactEventHTTP(t *testing.T, binary string) exactEventRun {
	t.Helper()
	addr, client := startupTestAddress(t)
	writer := newServiceClient(addr.String())
	for _, c := range []serviceClient{client, writer} {
		c.http.Transport = &http.Transport{}
		c.http.Timeout = 2 * time.Second
		t.Cleanup(c.http.CloseIdleConnections)
	}
	dir := privateDataDir(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	boot, cancelBoot := context.WithTimeout(ctx, 8*time.Second)
	defer cancelBoot()
	child := startChildWithReapTimeout(t, time.Second, binary, dir, addr.String(), "", "-ocsf=true")
	waitForCrashTestHealth(t, boot, client, child, addr.Port)
	client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
	cancelBoot()

	rows := exactEventRows(0, 80_200)
	post := func(rows []store.Row, timing *exactEventTiming) error {
		input := encodePackedJourneyBatch(rows)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", bytes.NewReader(input))
		if err != nil {
			return err
		}
		timing.start = time.Now()
		resp, err := writer.http.Do(req)
		if err != nil {
			return err
		}
		body, err := io.ReadAll(resp.Body)
		if err := errors.Join(err, resp.Body.Close()); err != nil {
			return err
		}
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("ingest at %s: %s %q", rows[0].TS, resp.Status, body)
		}
		timing.end = time.Now()
		return nil
	}
	var run exactEventRun
	run.samples = make(map[string][]time.Duration, 19)
	var seedStart, seedEnd time.Time
	for batch := range slices.Chunk(rows[:80_000], 1000) {
		var timing exactEventTiming
		requireCheckpointOK(t, post(batch, &timing))
		if seedStart.IsZero() {
			seedStart = timing.start
		}
		seedEnd = timing.end
	}
	run.seed = seedEnd.Sub(seedStart)
	checkpoint, cancelCheckpoint := context.WithDeadline(ctx, seedStart.Add(20*time.Second))
	defer cancelCheckpoint()
	waitPackedCondition(t, checkpoint, func() bool {
		_, body := client.expectResponseContext(t, checkpoint, http.MethodGet, "/checkpointz", "", http.StatusOK)
		var status checkpointStatus
		requireCheckpointOK(t, json.Unmarshal(body, &status))
		return status.Rows == 80_000
	})
	cancelCheckpoint()
	run.sidecars = exactEventAllocatedSidecars(t, dir)
	requireCheckpointOK(t, post(rows[80_000:], new(exactEventTiming)))

	stop := make(chan struct{})
	stopWriter := sync.OnceFunc(func() { close(stop) })
	var writerGroup sync.WaitGroup
	defer func() {
		stopWriter()
		writerGroup.Wait()
	}()
	var writes []exactEventTiming
	var writerErr error
	readStart := time.Now()
	writerGroup.Go(func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for i := 81_000; ; i += 16 {
			var timing exactEventTiming
			if writerErr = post(exactEventRows(i, 16), &timing); writerErr != nil {
				return
			}
			writes = append(writes, timing)
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	})

	var firstRead time.Time
	get := func(params url.Values) ([]byte, exactEventTiming) {
		path := "/events?" + params.Encode()
		before := time.Now()
		if firstRead.IsZero() {
			firstRead = before
		}
		_, body := client.expectResponseContext(t, ctx, http.MethodGet, path, "", http.StatusOK)
		return body, exactEventTiming{before, time.Now()}
	}
	params := func(start, end, limit int) url.Values {
		stamp := func(ms int) string {
			return eventEpoch.Add(time.Duration(ms) * time.Millisecond).Format(time.RFC3339Nano)
		}
		return url.Values{"start": {stamp(start)}, "end": {stamp(end)}, "limit": {strconv.Itoa(limit)}}
	}
	for sweep := 1; sweep <= 2; sweep++ {
		for k := range 200 {
			q := params(0, 81_000, 4)
			class, field, value := "3002", "user.name", "u"
			if k%2 != 0 {
				class, field, value = "1007", "process.cmd_line", "echo job"
			}
			q.Set("class_uid", class)
			q.Set(field, value+strconv.Itoa(k))
			add := func(outcome string, timing exactEventTiming) {
				d := timing.end.Sub(timing.start)
				for _, group := range []string{
					fmt.Sprintf("%d all", sweep), fmt.Sprintf("%d %s", sweep, class),
					fmt.Sprintf("%d %s", sweep, outcome), fmt.Sprintf("%d %s %s", sweep, class, outcome),
				} {
					run.samples[group] = append(run.samples[group], d)
				}
			}
			body, timing := get(q)
			add("hit", timing)
			checkExactEventResponse(t, body, []store.Row{rows[k], rows[k+80_000]}, k)
			q.Set(field, value+"-1")
			body, timing = get(q)
			add("miss", timing)
			if len(body) != 0 {
				t.Fatalf("exact miss returned %q", body)
			}
		}
	}
	var windows [20]exactEventTiming
	for i := range 20 {
		q := params(i*1000, (i+1)*1000, 500)
		q.Set("class_uid", "3002")
		want := make([]store.Row, 0, 500)
		for j := i * 1000; j < (i+1)*1000; j += 2 {
			want = append(want, rows[j])
		}
		body, timing := get(q)
		windows[i] = timing
		run.samples["bulk"] = append(run.samples["bulk"], timing.end.Sub(timing.start))
		checkExactEventResponse(t, body, want, i*1000)
	}
	stopWriter()
	writerGroup.Wait()
	requireCheckpointOK(t, writerErr)
	duringReads := 0
	for _, timing := range writes {
		if !timing.end.Before(firstRead) && timing.end.Before(windows[len(windows)-1].end) {
			duringReads++
		}
		t.Logf("writer request +%v, durable ACK +%v", timing.start.Sub(readStart), timing.end.Sub(readStart))
	}
	for i, timing := range windows {
		t.Logf("bulk window %02d request +%v, body EOF +%v (%v)", i, timing.start.Sub(readStart),
			timing.end.Sub(readStart), timing.end.Sub(timing.start))
	}
	if duringReads == 0 {
		t.Fatal("no durable write completed during event searches")
	}
	if err := child.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("shutdown: %v: %s", err, child.logs.String())
	}
	return run
}

func exactEventRows(first, n int) []store.Row {
	rows := make([]store.Row, n)
	for i := range rows {
		k := (first + i) % 80_000
		h := 1 + k%65535
		line := fmt.Sprintf("Jan  2 00:00:01 edge sshd[%d]: Accepted password for u%d from 2001:0DB8::%x port 4242 ssh2", k, k, h)
		if k%2 != 0 {
			line = fmt.Sprintf(`type=USER_CMD msg=audit(1767312000:%d): auid=1001 cmd="echo job%d" addr=2001:0DB8::%x res=success`, k, k, h)
		}
		rows[i] = store.Row{TS: eventEpoch.Add(time.Duration(first+i) * time.Millisecond), Line: line}
	}
	return rows
}

func checkExactEventResponse(t *testing.T, body []byte, want []store.Row, k int) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(body))
	for i, row := range want {
		var got struct {
			store.Row
			Event struct {
				Class   int               `json:"class_uid"`
				Status  int               `json:"status_id"`
				User    map[string]string `json:"user"`
				Process map[string]string `json:"process"`
				Source  map[string]string `json:"src_endpoint"`
			}
		}
		requireCheckpointOK(t, dec.Decode(&got))
		key := k
		if len(want) == 500 {
			key += 2 * i
		}
		class := 3002
		match := got.Event.User["name"] == "u"+strconv.Itoa(key)
		if key%2 != 0 {
			class = 1007
			match = got.Event.Process["cmd_line"] == "echo job"+strconv.Itoa(key)
		}
		if !match || got.Row != row || got.Event.Class != class || got.Event.Status != 1 ||
			got.Event.Source["ip"] != fmt.Sprintf("2001:db8::%x", 1+key%65535) {
			t.Fatalf("event %d = %+v, want class %d and row %+v", key, got, class, row)
		}
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		t.Fatalf("unexpected data after %d rows: %v", len(want), err)
	}
}

func exactEventAllocatedSidecars(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	for _, ext := range []string{".events", ".projected", ".event-directory"} {
		matches, err := filepath.Glob(filepath.Join(dir, "bog-segment-*"+ext))
		requireCheckpointOK(t, err)
		for _, path := range matches {
			stat, err := os.Stat(path)
			requireCheckpointOK(t, err)
			total += stat.Sys().(*syscall.Stat_t).Blocks * 512
		}
	}
	return total
}
