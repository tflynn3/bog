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
	handled, err := view.reader.ScanProjectedClassWindow(t.Context(), start, end, ingest.Authentication, len(want)+1, work, scratch,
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

func BenchmarkRetainedBulkEventWindow(b *testing.B) {
	s, err := openRetained(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := s.close(context.Background()); err != nil {
			b.Error(err)
		}
	})
	seed := exactEventRows(0, 6400)
	for i := 1; i < len(seed); i += 2 {
		seed[i].Line = "service=jobs request_id=unprojected"
	}
	for batch := range slices.Chunk(seed, 500) {
		if err := s.Append(encodePackedJourneyBatch(batch), batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.compact(b.Context(), compactionJob{cutoff: uint64(len(seed))}); err != nil {
		b.Fatal(err)
	}
	view, err := s.pin(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := view.closeOneShot(s); err != nil {
			b.Error(err)
		}
	})
	b.ReportAllocs()
	for b.Loop() {
		scratch := history.AcquireEventCandidateScratch()
		work := store.NewQueryWork(b.Context(), 8<<20)
		count := 0
		handled, err := view.reader.ScanProjectedClassWindow(b.Context(), seed[120].TS, seed[1120].TS,
			ingest.Authentication, 500, work, scratch, func(store.Row, ingest.OCSFEvent) error {
				count++
				return nil
			})
		scratch.Release()
		if err != nil || !handled || count != 500 {
			b.Fatalf("dense scan handled=%t, rows=%d: %v", handled, count, err)
		}
	}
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
