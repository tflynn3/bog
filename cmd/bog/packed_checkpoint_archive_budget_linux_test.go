package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

const archiveBudgetRows = 2_010_000

func archiveBudgetRow(i int, systemRows *int) store.Row {
	hash := func(n int) uint32 {
		sum := sha256.Sum256(strconv.AppendInt([]byte("bog-8.1:"), int64(n), 10))
		return binary.BigEndian.Uint32(sum[:4])
	}
	a, b, c := hash(i), hash(i+archiveBudgetRows), hash(i/4)
	j, sec := 7919*(i/20)%10000, i/3000%60
	ip := fmt.Sprintf("10.%d.%d.%d", a%16, a>>8%32, a>>16%256)
	var line string
	switch {
	case j < 2500:
		line = fmt.Sprintf("Jan  2 00:01:%02d edge%d sshd[%d]: %s %s for user%d from %s port %d ssh2", sec, b%128, i%32768, [...]string{"Accepted", "Failed"}[a%2], [...]string{"password", "publickey"}[b%2], c%512, ip, 1024+b%60000)
	case j < 5000:
		line = fmt.Sprintf(`%s - - [02/Jan/2026:00:01:%02d +0000] "%s /%s/t%d/obj%d?trace=%08x HTTP/1.1" %d %d`, ip, sec, [...]string{"GET", "POST", "HEAD"}[b%3], [...]string{"api", "assets", "admin"}[c%3], c%256, c%8192, c, [...]int{200, 304, 404, 503}[a%4], b%65536)
	case j < 6250:
		line = fmt.Sprintf("Jan  2 00:01:%02d host%d %s: %s job %08x for /var/%s/unit%d; elapsed=%dms", sec, b%128, [...]string{"systemd", "kernel", "cron"}[c%3], [...]string{"Scheduled", "Finished", "Retrying"}[a%3], c, [...]string{"run", "cache"}[b%2], c%1024, b%4096)
		(*systemRows)++
		if *systemRows%997 == 0 {
			line += " odd=Å\t0X00ff "
		}
	default:
		line = fmt.Sprintf("260102 0001%02d %d INFO dfs.DataNode: %s block blk_-%d src: /%s:%d dest: /10.0.%d.1:50010", sec, c%4096, [...]string{"Receiving", "Received", "Deleting"}[a%3], c, ip, 1024+b%60000, b%32)
	}
	return store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: line}
}

func TestPackedCheckpointArchiveAllocation(t *testing.T) {
	if os.Getenv("BOG_ARCHIVE_BUDGET_CHECK") != "1" {
		t.Skip("set BOG_ARCHIVE_BUDGET_CHECK=1 for the full allocation fixture")
	}
	const seedRows = 2_000_000
	// Use the first frozen Zstd size as a conservative bound for all five
	// successively larger prefixes.
	const maxAllocated = 25_277_234 * 9 / 10
	executable := buildPackedBog(t, t.Context(), "../..")
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	dir := privateDataDir(t)
	addr, reads := startupTestAddress(t)
	writes := newServiceClient(addr.String())
	for _, client := range []serviceClient{reads, writes} {
		client.http.Transport = &http.Transport{}
		client.http.Timeout = 3 * time.Second
		t.Cleanup(client.http.CloseIdleConnections)
	}
	launch := time.Now()
	p := startChildWithReapTimeout(t, time.Second, executable, dir, addr.String(), "", "-ocsf=true")
	boot, finish := context.WithTimeout(ctx, 8*time.Second)
	waitForCrashTestHealth(t, boot, reads, p, addr.Port)
	reads.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
	finish()

	var rows [1000]store.Row
	var firstWindow []store.Row
	systemRows, inputBytes := 0, 0
	fill := func(first int) []store.Row {
		for i := range rows {
			rows[i] = archiveBudgetRow(first+i, &systemRows)
			inputBytes += len(rows[i].Line) + 1
		}
		return rows[:]
	}
	for i := 0; i < seedRows; i += len(rows) {
		batch := fill(i)
		if i == 0 {
			firstWindow = slices.Clone(batch[:3])
		}
		writes.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(batch)), http.StatusNoContent)
	}
	t.Logf("seeded in %s", time.Since(launch))
	coverage, endCoverage := context.WithDeadline(ctx, launch.Add(95*time.Second))
	waitPackedCondition(t, coverage, func() bool {
		h, b := reads.expectResponseContext(t, coverage, http.MethodGet, "/checkpointz", "", http.StatusOK)
		status := decodeCheckpointStatus(t, h, b)
		return status.Rows == seedRows && status.ArchiveCount > 0
	})
	endCoverage()
	t.Logf("covered in %s", time.Since(launch))

	nextWrite := time.Now()
	prefixBytes := [...]int{210_046_785, 210_256_268, 210_466_001, 210_675_362, 210_884_720}
	for first := seedRows; first < archiveBudgetRows; first += 2 * len(rows) {
		waitArchiveWrite(t, ctx, nextWrite)
		odd := fill(first)
		writes.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(odd)), http.StatusNoContent)
		nextWrite = time.Now().Add(250 * time.Millisecond)
		stamp := odd[len(odd)-1].TS.Add(-time.Millisecond)
		liveWindow := make([]store.Row, 0, 3)
		for _, row := range odd {
			if row.TS.Equal(stamp) {
				liveWindow = append(liveWindow, row)
			}
		}
		next := string(encodePackedJourneyBatch(fill(first + len(rows))))
		// The published prefix counts include one extra byte per marked row.
		// Use an actual tab as specified, and account for that byte here.
		if want := prefixBytes[(first-seedRows)/(2*len(rows))] - systemRows/997; inputBytes != want {
			t.Fatalf("fixture prefix has %d bytes, want %d", inputBytes, want)
		}
		windows := [2][]store.Row{firstWindow, liveWindow}
		paths := [2]string{}
		read := func(i int) (time.Time, time.Time) {
			start := time.Now()
			_, body := reads.expectResponseContext(t, ctx, http.MethodGet, paths[i], "", http.StatusOK)
			end := time.Now()
			got, err := store.Decode(body)
			requireCheckpointOK(t, err)
			if !slices.Equal(got, windows[i]) {
				t.Fatalf("window %d yielded %+v, want %+v", i, got, windows[i])
			}
			return start, end
		}
		for i, w := range windows {
			params := url.Values{
				"start": {w[0].TS.Format(time.RFC3339Nano)},
				"end":   {w[0].TS.Add(time.Millisecond).Format(time.RFC3339Nano)},
			}
			paths[i] = "/query?" + params.Encode()
			read(i)
		}
		waitArchiveWrite(t, ctx, nextWrite)
		nextWrite = measureArchiveReadOverlap(t, ctx, writes, next, read).Add(250 * time.Millisecond)
		output, err := exec.CommandContext(ctx, "du", "-s", "-B1", dir).Output()
		requireCheckpointOK(t, err)
		fields := strings.Fields(string(output))
		if len(fields) < 2 {
			t.Fatalf("unexpected du output %q", output)
		}
		allocated, err := strconv.ParseInt(fields[0], 10, 64)
		requireCheckpointOK(t, err)
		_, classes := packedAllocation(t, dir)
		t.Logf("%d rows, %d allocated bytes by class %v", first+2*len(rows), allocated, classes)
		if allocated > maxAllocated {
			t.Errorf("allocated %d bytes, limit %d", allocated, maxAllocated)
		}
	}
	checkPackedVmHWM(t, p, 96<<10)
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
}

func measureArchiveReadOverlap(t *testing.T, ctx context.Context, writes serviceClient, payload string,
	read func(int) (time.Time, time.Time),
) time.Time {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	type writeResult struct {
		end time.Time
		err error
	}
	started := make(chan time.Time, 1)
	done := make(chan writeResult, 1)
	go func() {
		started <- time.Now()
		response, err := recoveryRequest(ctx, writes, http.MethodPost, "/ingest", "", payload)
		if err == nil && response.status != http.StatusNoContent {
			err = fmt.Errorf("even POST returned %d %q", response.status, response.body)
		}
		done <- writeResult{end: time.Now(), err: err}
	}()
	postStart := <-started
	var result writeResult
	defer func() {
		cancel()
		if result.end.IsZero() {
			<-done
		}
	}()
	const samplesPerWindow = 40
	var samples [2][]time.Duration
	var firstRead, lastRead time.Time
	for i := 0; ; i++ {
		window := i % 2
		start, end := read(window)
		if i == 0 {
			firstRead = start
		}
		lastRead = end
		samples[window] = append(samples[window], end.Sub(start))
		if window == 1 && len(samples[window]) >= samplesPerWindow && !result.end.IsZero() && result.end.Before(start) {
			break
		}
		if result.end.IsZero() {
			select {
			case result = <-done:
				requireCheckpointOK(t, result.err)
			default:
			}
		}
	}
	if result.end.IsZero() || !firstRead.Before(result.end) || !result.end.Before(lastRead) {
		t.Fatalf("timed reads [%s, %s] did not overlap and observe POST [%s, %s]", firstRead, lastRead, postStart, result.end)
	}
	for i, timings := range samples {
		slices.Sort(timings)
		p95 := timings[(95*len(timings)+99)/100-1]
		t.Logf("window %d p95 = %s", i, p95)
		if p95 > time.Millisecond {
			t.Errorf("window %d p95 exceeded 1 ms", i)
		}
	}
	return result.end
}

func waitArchiveWrite(t *testing.T, ctx context.Context, at time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
