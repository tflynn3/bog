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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestExactEventHTTPQualification(t *testing.T) {
	baseline := os.Getenv("BOG_EXACT_EVENT_BASELINE")
	if baseline == "" {
		t.Skip("set BOG_EXACT_EVENT_BASELINE to the binary from 814789a1d1513ef059edf9dfbd12417124a1ed8c")
	}
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	build, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	candidate := buildPackedBog(t, build, "../..")
	cancel()

	old := qualifyExactEventHTTP(t, baseline)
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
	post := func(rows []store.Row) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", bytes.NewReader(encodePackedJourneyBatch(rows)))
		if err != nil {
			return err
		}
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
		return nil
	}
	var run exactEventRun
	run.samples = make(map[string][]time.Duration, 9)
	seedStart := time.Now()
	for batch := range slices.Chunk(rows[:80_000], 1000) {
		requireCheckpointOK(t, post(batch))
	}
	run.seed = time.Since(seedStart)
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
	requireCheckpointOK(t, post(rows[80_000:]))

	stop := make(chan struct{})
	stopWriter := sync.OnceFunc(func() { close(stop) })
	var writerGroup sync.WaitGroup
	defer func() {
		stopWriter()
		writerGroup.Wait()
	}()
	var acks atomic.Int64
	var writerErr error
	writerGroup.Go(func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for i := 81_000; ; i += 16 {
			if writerErr = post(exactEventRows(i, 16)); writerErr != nil {
				return
			}
			acks.Add(1)
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	})

	get := func(params url.Values, group string) []byte {
		path := "/events?" + params.Encode()
		before := time.Now()
		_, body := client.expectResponseContext(t, ctx, http.MethodGet, path, "", http.StatusOK)
		run.samples[group] = append(run.samples[group], time.Since(before))
		return body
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
			group := fmt.Sprintf("%d %s", sweep, class)
			body := get(q, group+" hit")
			checkExactEventResponse(t, body, []store.Row{rows[k], rows[k+80_000]}, k)
			q.Set(field, value+"-1")
			if body := get(q, group+" miss"); len(body) != 0 {
				t.Fatalf("exact miss returned %q", body)
			}
		}
	}
	overlapping := acks.Load()
	if overlapping == 0 {
		t.Fatal("no durable write completed during exact searches")
	}

	for i := range 20 {
		q := params(i*1000, (i+1)*1000, 500)
		q.Set("class_uid", "3002")
		want := make([]store.Row, 0, 500)
		for j := i * 1000; j < (i+1)*1000; j += 2 {
			want = append(want, rows[j])
		}
		checkExactEventResponse(t, get(q, "bulk"), want, i*1000)
	}
	stopWriter()
	writerGroup.Wait()
	requireCheckpointOK(t, writerErr)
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
		line := fmt.Sprintf("Jan 2 00:00:01 edge sshd[%d]: Accepted password for u%d from 2001:0DB8::%x port 4242 ssh2", k, k, h)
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
