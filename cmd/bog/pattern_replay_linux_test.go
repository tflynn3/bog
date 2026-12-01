//go:build linux

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/history"
	"bog/internal/patterns"
	"bog/internal/store"
)

const (
	patternReplayRows   = 65536
	patternReplayCutoff = patternReplayRows / 2
)

var patternReplayStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func patternReplayRow(i int) store.Row {
	hash := func(n int) [32]byte { return sha256.Sum256([]byte(fmt.Sprintf("%d/%d", i, n))) }
	h0, h1, h2, h3 := hash(0), hash(1), hash(2), hash(3)
	var line string
	switch i % 3 {
	case 0:
		line = fmt.Sprintf("dispatch job=%x attempt=%d trace=%x payload=/var/spool/%x checksum=%x", h0, 2+8*(i%2), h1, h2, h3)
	case 1:
		line = fmt.Sprintf("10.1.%d.%d GET /v1/artifacts/%x?trace=%x status=206 etag=%x agent=worker/%x", i/256%256, i%256, h0, h1, h2, h3)
	case 2:
		line = fmt.Sprintf("storage device=/dev/disk/by-id/%x sector=%d request=%x checksum=%x peer=%x", h0, i, h1, h2, h3)
	}
	return store.Row{TS: patternReplayStart.Add(time.Duration(i) * time.Millisecond), Line: line}
}

func patternReplayBatch(t testing.TB, from, end int) ([]byte, []store.Row) {
	t.Helper()
	rows := make([]store.Row, 0, end-from)
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for i := from; i < end; i++ {
		row := patternReplayRow(i)
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return body.Bytes(), rows
}

func BenchmarkPatternReplay(b *testing.B) {
	ctx := b.Context()
	dir := b.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		b.Fatal(err)
	}
	owner, err := openRetained(dir)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := owner.close(context.Background()); err != nil {
			b.Error(err)
		}
	})
	for from := 0; from < patternReplayRows; {
		end := min(from+1000, patternReplayRows)
		if from < patternReplayCutoff {
			end = min(end, patternReplayCutoff)
		}
		payload, rows := patternReplayBatch(b, from, end)
		if err := owner.Append(payload, rows); err != nil {
			b.Fatal(err)
		}
		if end == patternReplayCutoff {
			if err := owner.compact(ctx, compactionJob{cutoff: patternReplayCutoff}); err != nil {
				b.Fatal(err)
			}
		}
		from = end
	}

	source := &patternRuntime{servingSearchSource: owner}
	b.Run("capture", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for range patternReplayRows / 2048 {
				capture, err := source.OpenPatternRows(ctx, store.NewQueryWork(ctx, ^uint64(0)))
				if err != nil {
					b.Fatal(err)
				}
				if err := capture.Close(); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	for _, tc := range []struct {
		name      string
		from, end uint64
	}{
		{"checkpoint_visit", 0, patternReplayCutoff},
		{"wal_visit", patternReplayCutoff, patternReplayRows},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var scratch history.WatchScanScratch
			for b.Loop() {
				var seen uint64
				for from := tc.from; from < tc.end; from += 2048 {
					work := store.NewQueryWork(ctx, ^uint64(0))
					capture, err := source.openPatternRows(ctx, work, &scratch)
					if err != nil {
						b.Fatal(err)
					}
					err = capture.Visit(ctx, patternReplayStart, patternReplayStart.Add(time.Minute*2),
						from, min(from+2048, tc.end), work, func(_ uint64, _ store.Row) error {
							seen++
							return nil
						})
					if err := errors.Join(err, capture.Close()); err != nil {
						b.Fatal(err)
					}
				}
				if seen != tc.end-tc.from {
					b.Fatalf("visited %d rows, want %d", seen, tc.end-tc.from)
				}
			}
		})
	}
	b.Run("learner", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			l := startPatterns(ctx, owner, nil).learner
			replay, cancel := context.WithTimeout(ctx, 20*time.Second)
			tick := time.NewTicker(time.Millisecond)
			for l.Model().Through() < patternReplayRows && replay.Err() == nil {
				select {
				case <-tick.C:
				case <-replay.Done():
				}
			}
			tick.Stop()
			l.Stop()
			replayErr := replay.Err()
			cancel()
			shutdown, cancelShutdown := context.WithTimeout(ctx, 3*time.Second)
			err := l.Wait(shutdown)
			cancelShutdown()
			if err := errors.Join(replayErr, err); err != nil {
				b.Fatal(err)
			}
		}
	})
}

type patternReplayResult struct {
	store.Row
	Pattern string
	Fields  []patterns.Value
}

func readPatternReplayRows(t *testing.T, ctx context.Context, client serviceClient, params url.Values) map[time.Time]patternReplayResult {
	t.Helper()
	_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/patterns/rows?"+params.Encode(), "", http.StatusOK)
	dec := json.NewDecoder(bytes.NewReader(body))
	rows := make(map[time.Time]patternReplayResult)
	for {
		var result patternReplayResult
		err := dec.Decode(&result)
		if err == io.EOF {
			return rows
		}
		requireCheckpointOK(t, err)
		if _, exists := rows[result.TS]; exists {
			t.Fatalf("duplicate pattern row at %v", result.TS)
		}
		rows[result.TS] = result
	}
}

func TestPatternReplayAfterCrash(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 4 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	start := func() (*child, time.Duration) {
		t.Helper()
		at := time.Now()
		boot, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "")
		waitForCrashTestHealth(t, boot, client, p, addr.Port)
		return p, time.Since(at)
	}
	status := func(ctx context.Context) checkpointStatus {
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, h, body)
	}
	ingest := func(ctx context.Context, from, through int) {
		t.Helper()
		for from < through {
			end := min(from+1000, through)
			payload, _ := patternReplayBatch(t, from, end)
			client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
			from = end
		}
	}
	p, _ := start()
	fill, cancelFill := context.WithTimeout(ctx, 30*time.Second)
	defer cancelFill()
	ingest(fill, 0, patternReplayCutoff)
	ingest(fill, patternReplayCutoff, patternReplayRows)
	cancelFill()
	publish, cancelPublish := context.WithTimeout(ctx, 15*time.Second)
	defer cancelPublish()
	client.expectResponseContext(t, publish, http.MethodPost,
		fmt.Sprintf("/_capacity/compaction?cutoff=%d&action=start", patternReplayCutoff), "", http.StatusOK)
	waitPackedCondition(t, publish, func() bool { return status(publish).Rows == patternReplayCutoff })
	cancelPublish()
	client.http.CloseIdleConnections()
	err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL, got %v: %s", err, p.logs.String())
	}

	p, startup := start()
	at := time.Now()
	replay, cancelReplay := context.WithTimeout(ctx, 20*time.Second)
	defer cancelReplay()
	ingest(replay, patternReplayRows, patternReplayRows+6)
	if got := status(replay).Rows; got != patternReplayCutoff {
		t.Fatalf("checkpoint advanced during replay: %d", got)
	}
	window := func(from, end int) url.Values {
		return url.Values{
			"start": {patternReplayStart.Add(time.Duration(from) * time.Millisecond).Format(time.RFC3339Nano)},
			"end":   {patternReplayStart.Add(time.Duration(end) * time.Millisecond).Format(time.RFC3339Nano)},
			"limit": {"1000"},
		}
	}
	first, last := window(0, 6), window(65538, 65542)
	wants := []store.Row{patternReplayRow(0), patternReplayRow(3), patternReplayRow(65538), patternReplayRow(65541)}
	var found [4]patternReplayResult
	lag := func() float64 {
		t.Helper()
		_, samples := scrapeMetrics(t, client)
		value, ok := samples["bog_patterns_lag_rows"]
		if !ok {
			t.Fatal("missing learner lag gauge")
		}
		return value
	}
	initialLag := lag()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		old := readPatternReplayRows(t, replay, client, first)
		newRows := readPatternReplayRows(t, replay, client, last)
		found = [4]patternReplayResult{old[wants[0].TS], old[wants[1].TS], newRows[wants[2].TS], newRows[wants[3].TS]}
		if found[0].Pattern != "" && found[1].Pattern != "" && found[2].Pattern != "" && found[3].Pattern != "" {
			break
		}
		select {
		case <-ticker.C:
		case <-replay.Done():
			t.Fatalf("dispatch rows did not appear, lag %.0f (initially %.0f): %v\n%s", lag(), initialLag, found, p.logs.String())
		}
	}
	elapsed := time.Since(at)
	var pattern, attempt string
	for i, row := range found {
		if i == 0 {
			pattern = row.Pattern
		}
		if row.Row != wants[i] || row.Pattern != pattern {
			t.Fatalf("dispatch %d: %+v, want %+v with pattern %s", i, row, wants[i], pattern)
		}
		ok := false
		for _, field := range row.Fields {
			if field.Type != patterns.Integer || field.Value != float64(2+8*(i%2)) {
				continue
			}
			if i == 0 {
				attempt = field.ID
			}
			ok = field.ID == attempt && attempt != ""
			if ok {
				break
			}
		}
		if !ok {
			t.Fatalf("dispatch %d has no common integer field: %+v", i, row.Fields)
		}
	}
	last.Set("pattern", pattern)
	last.Set("field", attempt)
	last.Set("op", "gte")
	last.Set("value", "10")
	if rows := readPatternReplayRows(t, ctx, client, last); len(rows) != 1 || rows[wants[3].TS].Row != wants[3] {
		t.Fatalf("gte=10 results: %+v", rows)
	}
	if home := client.expect(t, http.MethodGet, "/", "", http.StatusOK); !bytes.Contains(home, []byte(`href="/patterns"`)) {
		t.Fatal("home page does not link to Patterns")
	}
	page := client.expect(t, http.MethodGet, "/patterns?"+last.Encode(), "", http.StatusOK)
	selected := fmt.Sprintf(`value="%s" selected>attempt (integer, inferred)</option>`, attempt)
	if !bytes.Contains(page, []byte(selected)) || !bytes.Contains(page, []byte(wants[3].Line)) ||
		bytes.Contains(page, []byte(wants[2].Line)) {
		t.Fatal("Patterns page did not show the inferred field and exact filtered row")
	}

	finalLag := lag()
	statusData, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
	requireCheckpointOK(t, err)
	var peak uint64
	for line := range strings.SplitSeq(string(statusData), "\n") {
		if raw, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			fields := strings.Fields(raw)
			if len(fields) != 2 || fields[1] != "kB" {
				t.Fatalf("invalid VmHWM: %q", line)
			}
			peak, err = strconv.ParseUint(fields[0], 10, 64)
			requireCheckpointOK(t, err)
			break
		}
	}
	t.Logf("ready in %v, required dispatch rows in %v after health, VmHWM %d KiB, learner lag %.0f -> %.0f rows",
		startup, elapsed, peak, initialLag, finalLag)
	if peak == 0 || peak > 192<<10 || finalLag != 0 {
		t.Fatalf("unexpected peak RSS %d KiB or final learner lag %.0f", peak, finalLag)
	}
	client.http.CloseIdleConnections()
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 8*time.Second))
}

// A form load followed by a single rows request must see acknowledged data
// even when the shared learner was idle before the writes.
func TestPatternReplayFirstScopedReadAfterIngest(t *testing.T) {
	const configuration = `{"projects":["alpha","beta"],"accounts":{
		"writer":{"password":"writer","grants":{"alpha":["send"],"beta":["send"]}},
		"reader":{"password":"reader","grants":{"alpha":["search"]}}
	}}`
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	conf := writeProjectFixture(t, configuration, 0600)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 4 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "", "-project-config", conf)
	startup, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, startup, client, p, addr.Port)
	cancel()

	const rawLine = "dispatch job=alpha-23 attempt=23"
	stamp := patternReplayStart.Add(24 * time.Hour)
	for _, project := range []string{"alpha", "beta"} {
		rows := make([]store.Row, 0, 33)
		for i := 1; i <= 32; i++ {
			rows = append(rows, store.Row{TS: stamp.Add(time.Duration(i) * time.Millisecond),
				Line: fmt.Sprintf("dispatch job=%s-%d attempt=%d", project, i, i)})
		}
		if project == "alpha" {
			rows = append(rows, store.Row{TS: stamp.Add(33 * time.Millisecond),
				Line: "Jan 2 03:04:05 example sshd[42]: Accepted publickey for ana from 192.0.2.10 port 4242 ssh2"})
		}
		ingestSharedTimelineRows(t, client, project, rows...)
	}

	const path = "/projects/alpha/patterns"
	page := sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", http.StatusOK)
	if !strings.Contains(page, "attempt (integer, inferred)") {
		t.Error("first Patterns page did not include the inferred attempt field")
	}
	const bounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:01Z"
	raw := sharedTimelineResponse(t, client, http.MethodGet, path+"/rows?"+bounds, "reader", "", http.StatusOK)
	dec := json.NewDecoder(strings.NewReader(raw))
	var match patternReplayResult
	for {
		err := dec.Decode(&match)
		if err == io.EOF {
			t.Fatal("first Patterns query did not return alpha row 23")
		}
		requireCheckpointOK(t, err)
		if match.Line == rawLine && match.TS.Equal(stamp.Add(23*time.Millisecond)) {
			break
		}
	}
	for _, field := range match.Fields {
		if field.Type == patterns.Integer && field.Value == float64(23) {
			query := url.Values{"pattern": {match.Pattern}, "field": {field.ID}, "op": {"eq"}, "value": {"23"}}
			filtered := sharedTimelineResponse(t, client, http.MethodGet, path+"/rows?"+bounds+"&"+query.Encode(), "reader", "", http.StatusOK)
			var result patternReplayResult
			requireCheckpointOK(t, json.Unmarshal([]byte(filtered), &result))
			if result.Row != match.Row || result.Pattern != match.Pattern {
				t.Fatalf("filtered row = %+v, want %+v", result, match)
			}
			client.http.CloseIdleConnections()
			requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 8*time.Second))
			return
		}
	}
	t.Fatalf("alpha row 23 did not include its integer field: %+v", match)
}
