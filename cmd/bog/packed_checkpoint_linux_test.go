package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"bog/internal/backup"
	"bog/internal/store"
)

var packedJourneyStart = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func TestPackedCheckpointAbruptRestart(t *testing.T) {
	rows := packedCrashRows()
	witnesses := addPackedSSHWitnesses(rows)
	runPackedCheckpointWalk(t, rows, packedWalkOptions{maxAllocated: 128 << 10, witnesses: witnesses, backup: true})
}

func TestPackedCheckpointV3Upgrade(t *testing.T) {
	baseline := os.Getenv("BOG_PACKED_BASELINE")
	if baseline == "" {
		t.Skip("set BOG_PACKED_BASELINE to the v7.0.0 binary")
	}
	rows, witnesses := packedUpgradeRows()
	late := store.Row{TS: packedJourneyStart, Line: " \tcafé\r\n\x00" + strings.Repeat("λ", 1200) + " "}
	runPackedCheckpointWalk(t, rows, packedWalkOptions{
		firstBinary: baseline, witnesses: witnesses, backup: true, batchSize: 512, tail: []store.Row{late, late},
	})
}

func TestPackedCheckpointV75UpgradeCrash(t *testing.T) {
	const baselineCommit = "276bc9b1bd53949687565f004130e51c95028666"
	build, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if err := exec.CommandContext(build, "git", "cat-file", "-e", baselineCommit+"^{commit}").Run(); err != nil {
		t.Skipf("requires local v7.5.0 commit %s (fetch history before running)", baselineCommit)
	}
	baselineDir := t.TempDir()
	archive := filepath.Join(t.TempDir(), "v7.5.0.tar")
	const repoRoot = "../.."
	if out, err := exec.CommandContext(build, "git", "-C", repoRoot, "archive", "--output="+archive, baselineCommit).CombinedOutput(); err != nil {
		t.Fatalf("archive v7.5.0: %v\n%s", err, out)
	}
	if out, err := exec.CommandContext(build, "tar", "-xf", archive, "-C", baselineDir).CombinedOutput(); err != nil {
		t.Fatalf("extract v7.5.0: %v\n%s", err, out)
	}
	baseline := buildPackedBog(t, build, baselineDir)
	candidate := buildPackedBog(t, build, repoRoot)
	cancelBuild()

	const (
		baselineRows = 48_000
		selectedRows = 96_000
		writers      = 8
		batchSize    = 500
	)
	rows := make([]store.Row, selectedRows+writers*batchSize)
	for i := range rows {
		sum := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
		rows[i] = store.Row{
			TS:   packedJourneyStart.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("service=api request_id=%x worker=%d code=%d", sum[:12], i%101, 200+i%5),
		}
	}
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	addr, client := startupTestAddress(t)
	var clients [writers]serviceClient
	for i := range clients {
		clients[i] = newServiceClient(addr.String())
		clients[i].http.Transport = &http.Transport{}
		clients[i].http.Timeout = 4 * time.Second
		t.Cleanup(clients[i].http.CloseIdleConnections)
	}
	dir := privateDataDir(t)
	start := func(binary string) *child {
		t.Helper()
		boot, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "")
		waitForCrashTestHealth(t, boot, client, p, addr.Port)
		client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("shutdown: %v: %s", err, p.logs.String())
		}
	}
	submit := func(worker, first int) (int, error) {
		payload := encodePackedJourneyBatch(rows[first : first+batchSize])
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", bytes.NewReader(payload))
		if err != nil {
			return 0, err
		}
		resp, err := clients[worker].http.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			return resp.StatusCode, fmt.Errorf("ingest rows starting at %d: %s %s", first, resp.Status, body)
		}
		return resp.StatusCode, nil
	}
	ingest := func(first, end, concurrency int) {
		t.Helper()
		var group sync.WaitGroup
		var failures [writers]error
		for worker := range concurrency {
			group.Go(func() {
				for i := first + worker*batchSize; i < end; i += concurrency * batchSize {
					if _, err := submit(worker, i); err != nil {
						failures[worker] = fmt.Errorf("batch at row %d: %w", i, err)
						return
					}
				}
			})
		}
		group.Wait()
		requireCheckpointOK(t, errors.Join(failures[:]...))
	}
	waitSelected := func(want uint64, legacy bool) {
		t.Helper()
		waitPackedCondition(t, ctx, func() bool {
			h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
			if legacy {
				var status checkpointStatus
				requireCheckpointOK(t, json.Unmarshal(body, &status))
				return status.Rows == want
			}
			status := decodeCheckpointStatus(t, h, body)
			return status.ArchivedRows == want && status.Rows == want
		})
	}

	p := start(baseline)
	ingest(0, baselineRows, 1)
	waitSelected(baselineRows, true)
	stop(p)

	p = start(candidate)
	params := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339)},
		"end":   {rows[1].TS.Format(time.RFC3339Nano)},
		"limit": {"1000"},
	}
	_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
	first, err := store.Decode(body)
	requireCheckpointOK(t, err)
	if !slices.Equal(first, rows[:1]) {
		t.Fatalf("first row after in-place upgrade = %+v, want %+v", first, rows[0])
	}
	ingest(baselineRows, selectedRows, writers)
	waitSelected(selectedRows, false)
	t.Log("before SIGKILL")
	checkPackedVmHWM(t, p, 65_536)

	type result struct {
		worker int
		code   int
		err    error
	}
	results := make(chan result, writers)
	send := make(chan struct{})
	for worker := range writers {
		go func() {
			<-send
			code, err := submit(worker, selectedRows+worker*batchSize)
			results <- result{worker, code, err}
		}()
	}
	close(send)
	var acknowledged [writers]bool
	var failures, unknown []error
	ackCount := 0
	for range writers {
		r := <-results
		switch r.code {
		case http.StatusNoContent:
			if ackCount == 0 {
				killErr := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
				var exit *exec.ExitError
				if !errors.As(killErr, &exit) {
					t.Fatalf("expected SIGKILL exit: %v: %s", killErr, p.logs.String())
				}
				if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
					t.Fatalf("child exited without SIGKILL: %v", exit)
				}
			}
			acknowledged[r.worker] = true
			ackCount++
		case 0:
			// Without an HTTP response the commit outcome is unknown.
			unknown = append(unknown, r.err)
		default:
			failures = append(failures, r.err)
		}
	}
	requireCheckpointOK(t, errors.Join(failures...))
	if ackCount == 0 {
		t.Fatalf("no crash batch received 204: %v", errors.Join(unknown...))
	}
	for _, writer := range clients {
		writer.http.CloseIdleConnections()
	}

	p = start(candidate)
	params.Set("end", packedJourneyStart.Add(24*time.Hour).Format(time.RFC3339))
	params.Set("page", "1")
	prefix, previous := 0, -1
	var recovered [writers]int
	for {
		h, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		page, err := store.Decode(body)
		requireCheckpointOK(t, err)
		if len(page) == 0 {
			t.Fatal("recovery cursor returned an empty page")
		}
		for _, row := range page {
			i := int(row.TS.Sub(packedJourneyStart) / time.Millisecond)
			if i <= previous || i >= len(rows) || row != rows[i] {
				t.Fatalf("unexpected recovered row after fixture index %d: %+v", previous, row)
			}
			previous = i
			if i < selectedRows {
				if i != prefix {
					t.Fatalf("missing acknowledged row %d before row %d", prefix, i)
				}
				prefix++
			} else {
				recovered[(i-selectedRows)/batchSize]++
			}
		}
		next := h.Get("Bog-Next-Cursor")
		if next == "" {
			break
		}
		params.Del("page")
		params.Set("cursor", next)
	}
	if prefix != selectedRows {
		t.Fatalf("recovered %d of %d acknowledged checkpoint rows", prefix, selectedRows)
	}
	for worker, n := range recovered {
		if n != batchSize && (acknowledged[worker] || n != 0) {
			t.Fatalf("crash batch %d (acknowledged=%t) recovered %d of %d rows", worker, acknowledged[worker], n, batchSize)
		}
	}
	t.Logf("recovered %d checkpoint rows and crash batch counts %v after %d acknowledgments", prefix, recovered, ackCount)
	t.Log("after restart and cursor walk")
	checkPackedVmHWM(t, p, 65_536)
	stop(p)
}

func buildPackedBog(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	executable := filepath.Join(t.TempDir(), "bog")
	cmd := exec.CommandContext(ctx, "go", "build", "-o", executable, "./cmd/bog")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOPROXY=off", "GOSUMDB=off", "GOTOOLCHAIN=local", "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	return executable
}

func packedUpgradeRows() ([]store.Row, []packedSSHWitness) {
	rows := make([]store.Row, 8192)
	var witnesses []packedSSHWitness
	for i := range rows {
		user, ip := "bob", "198.51.100.9"
		switch i {
		case 7:
			user, ip = "ana", "192.0.2.7"
		case 4103:
			user, ip = "lee", "192.0.2.8"
		}
		rows[i] = store.Row{
			TS:   packedJourneyStart.Add(time.Duration(i/2) * time.Millisecond),
			Line: fmt.Sprintf("Jan  2 00:00:00 edge sshd[%d]: Accepted password for %s from %s port 2222 ssh2", i+1000, user, ip),
		}
		if i == 7 || i == 4103 {
			witnesses = append(witnesses, packedSSHWitness{"src_endpoint.ip=" + ip, rows[i]})
		}
	}
	return rows, witnesses
}

func packedCrashRows() []store.Row {
	rows := make([]store.Row, 4600)
	for i := range rows {
		a := uint32(i) * 0x9e3779b9
		b := ^a
		line := fmt.Sprintf("café λ request=%06d block=-%d from=%d.%d.%d.%d id=0x%08X%08x",
			i, uint64(a)<<32|uint64(b), byte(a>>24), byte(a>>16), byte(a>>8), byte(a), a, b)
		if i%47 == 0 {
			line = fmt.Sprintf(" %x %s arbitrary\r\n\x00 ", i, strings.Repeat("λ", 620))
		}
		rows[i] = store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: line}
	}
	return rows
}

// The source files are supplied out of band from Loghub. This test measures
// the entire allocated database, including indexes, and checks every line
// across the two process lifetimes via the public API.
func TestPackedCheckpointLoghubBudget(t *testing.T) {
	dir := os.Getenv("BOG_PACKED_LOGHUB_DIR")
	if dir == "" {
		t.Skip("set BOG_PACKED_LOGHUB_DIR to the four Loghub source extracts")
	}
	var rows []store.Row
	for _, source := range []struct {
		name string
		rows int
	}{
		{"OpenSSH.log", 50000},
		{"Apache.log", 50000},
		{"Linux.log", 25000},
		{"HDFS.log", 75000},
	} {
		func() {
			f, err := os.Open(filepath.Join(dir, source.name))
			requireCheckpointOK(t, err)
			defer func() { requireCheckpointOK(t, f.Close()) }()
			lines := bufio.NewScanner(f)
			for i := 0; i < source.rows; i++ {
				if !lines.Scan() {
					t.Fatalf("read %s line %d: %v", source.name, i+1, lines.Err())
				}
				key := packedJourneyStart.Add(time.Duration(len(rows)/3) * time.Millisecond)
				line := lines.Text()
				if !utf8.ValidString(line) {
					// Match JSON ingest's replacement of each invalid byte.
					line = string([]rune(line))
				}
				rows = append(rows, store.Row{TS: key, Line: line})
			}
		}()
	}
	runPackedCheckpointWalk(t, rows, packedWalkOptions{maxAllocated: 1_354_971})
}

// This fixture mirrors the published 7.1 allocation journey, including the
// input size and automatic publication on both binaries.
func TestPackedCheckpointAllocatedBudget(t *testing.T) {
	if os.Getenv("BOG_PACKED_BUDGET_CHECK") != "1" {
		t.Skip("set BOG_PACKED_BUDGET_CHECK=1 to measure the 200,000-row fixture")
	}
	rows := make([]store.Row, 200_000)
	hash := func(i int) uint32 {
		sum := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
		return binary.BigEndian.Uint32(sum[:4])
	}
	for i := range rows {
		a, b, c := hash(i), hash(i+len(rows)), hash(i/4)
		j, sec := 7919*(i/20)%10000, i/3000%60
		ip := fmt.Sprintf("10.%d.%d.%d", a%16, a>>8%32, a>>16%256)
		var line string
		switch {
		case j < 2500:
			line = fmt.Sprintf("Jan  2 00:01:%02d edge%d sshd[%d]: %s %s for user%d from %s port %d ssh2",
				sec, b%128, i%32768, [...]string{"Accepted", "Failed"}[a%2], [...]string{"password", "publickey"}[b%2],
				c%512, ip, 1024+b%60000)
		case j < 5000:
			line = fmt.Sprintf(`%s - - [02/Jan/2026:00:01:%02d +0000] "%s /%s/t%d/obj%d?trace=%08x HTTP/1.1" %d %d`,
				ip, sec, [...]string{"GET", "POST", "HEAD"}[b%3], [...]string{"api", "assets", "admin"}[c%3],
				c%256, c%8192, c, [...]int{200, 304, 404, 503}[a%4], b%65536)
		case j < 6250:
			line = fmt.Sprintf("Jan  2 00:01:%02d host%d %s: %s job %08x for /var/%s/unit%d; elapsed=%dms",
				sec, b%128, [...]string{"systemd", "kernel", "cron"}[c%3], [...]string{"Scheduled", "Finished", "Retrying"}[a%3],
				c, [...]string{"run", "cache"}[b%2], c%1024, b%4096)
		default:
			line = fmt.Sprintf("260102 0001%02d %d INFO dfs.DataNode: %s block blk_-%d src: /%s:%d dest: /10.0.%d.1:50010",
				sec, c%4096, [...]string{"Receiving", "Received", "Deleting"}[a%3], c, ip, 1024+b%60000, b%32)
		}
		rows[i] = store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: line}
	}
	baseline := os.Getenv("BOG_PACKED_BASELINE")
	if baseline == "" {
		t.Fatal("set BOG_PACKED_BASELINE to the v7.0.0 binary")
	}
	old := runPackedCheckpointWalk(t, rows, packedWalkOptions{binary: baseline, measureOnly: true, automatic: true})
	size := runPackedCheckpointWalk(t, rows, packedWalkOptions{automatic: true})
	if size > 3_500_000 || 2*size >= old {
		t.Fatalf("allocated %d bytes, want at most 3,500,000 and strictly less than half of v7.0.0's %d bytes", size, old)
	}
}

func encodePackedJourneyBatch(rows []store.Row) []byte {
	var payload []byte
	for _, row := range rows {
		payload = append(payload, `{"ts":"`...)
		payload = row.TS.AppendFormat(payload, "2006-01-02T15:04:05.000Z")
		payload = append(payload, `","line":`...)
		payload = strconv.AppendQuote(payload, row.Line)
		payload = append(payload, '}', '\n')
	}
	return payload
}

type packedSSHWitness struct {
	query string
	row   store.Row
}

func addPackedSSHWitnesses(rows []store.Row) []packedSSHWitness {
	// The other occurrences share the exact template while the two witnesses
	// have their own user, status, and address combinations.
	for i := range 48 {
		status := "Accepted password for witness-ok"
		if i%2 == 1 {
			status = "Failed password for invalid user witness-bad"
		}
		rows[i].Line = fmt.Sprintf("Jan  2 00:00:01 ssh01 sshd[%d]: %s from 192.0.2.%d port %d ssh2", i, status, 100+i, 2300+i)
	}
	return []packedSSHWitness{
		{"status_id=1&user.name=witness-ok&src_endpoint.ip=192.0.2.100", rows[0]},
		{"status_id=2&user.name=witness-bad&src_endpoint.ip=192.0.2.101", rows[1]},
	}
}

type packedWalkOptions struct {
	binary       string
	firstBinary  string
	backup       bool
	maxAllocated int64
	measureOnly  bool
	automatic    bool
	batchSize    int
	tail         []store.Row
	witnesses    []packedSSHWitness
}

func runPackedCheckpointWalk(t *testing.T, rows []store.Row, opts packedWalkOptions) int64 {
	t.Helper()
	if opts.automatic {
		t.Setenv("BOG_CAPACITY_CONTROL", "")
	} else {
		t.Setenv("BOG_CAPACITY_CONTROL", "1")
	}
	executable := opts.binary
	if executable == "" {
		executable = filepath.Join(t.TempDir(), "bog")
		build, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
		out, err := exec.CommandContext(build, "go", "build", "-o", executable, ".").CombinedOutput()
		cancelBuild()
		if err != nil {
			t.Fatalf("build bog: %v\n%s", err, out)
		}
	}
	probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	requireCheckpointOK(t, err)
	addr := probe.Addr().(*net.TCPAddr)
	requireCheckpointOK(t, probe.Close())
	dir := privateDataDir(t)
	client := newServiceClient(addr.String())
	client.http.Transport = &http.Transport{}
	client.http.Timeout = 4 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	var flags []string
	var backupDir string
	if opts.backup {
		backupDir = t.TempDir()
		flags = []string{"-backup-dir", backupDir}
	}
	start := func(ctx context.Context, executable string) *child {
		p := startChild(t, executable, dir, addr.String(), "", flags...)
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	usingBaseline := opts.firstBinary != ""
	status := func(ctx context.Context) checkpointStatus {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		if usingBaseline {
			var status checkpointStatus
			if err := json.Unmarshal(body, &status); err != nil {
				t.Fatalf("decode baseline checkpoint status: %v", err)
			}
			return status
		}
		return decodeCheckpointStatus(t, header, body)
	}

	boot, cancelBoot := context.WithTimeout(t.Context(), 8*time.Second)
	first := executable
	if opts.firstBinary != "" {
		first = opts.firstBinary
	}
	p := start(boot, first)
	cancelBoot()
	ingestTimeout := 90 * time.Second
	if opts.automatic {
		ingestTimeout = 15 * time.Second
	}
	ingest, cancelIngest := context.WithTimeout(t.Context(), ingestTimeout)
	defer cancelIngest()
	batchSize := opts.batchSize
	if batchSize == 0 {
		batchSize = 1000
	}
	cutoff := len(rows) / 2 / batchSize * batchSize
	ranges := [][2]int{{0, cutoff}, {cutoff, len(rows)}}
	if opts.automatic {
		ranges = [][2]int{{0, len(rows)}}
	}
	var wireBytes int
	for _, bounds := range ranges {
		if bounds[0] != 0 && opts.firstBinary != "" {
			p.stop(t)
			usingBaseline = false
			restart, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			p = start(restart, executable)
			cancel()
		}
		for i := bounds[0]; i < bounds[1]; {
			end := min(i+batchSize, bounds[1])
			var payload []byte
			if opts.automatic {
				payload = encodePackedJourneyBatch(rows[i:end])
				wireBytes += len(payload)
			} else {
				payload = encodeCheckpointBatch(t, rows[i:end])
			}
			client.expectResponseContext(t, ingest, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
			i = end
		}
		if opts.automatic {
			if wireBytes != 29_681_889 {
				t.Fatalf("fixture has %d wire bytes, want 29,681,889", wireBytes)
			}
			continue
		}
		publish, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		publishPath := "/_capacity/compaction?cutoff=" + strconv.Itoa(bounds[1])
		client.expectResponseContext(t, publish, http.MethodPost, publishPath+"&action=start", "", http.StatusOK)
		waitPackedCondition(t, publish, func() bool {
			return status(publish).Rows == uint64(bounds[1])
		})
		cancel()
	}
	cancelIngest()

	allocCtx, cancelAlloc := context.WithTimeout(t.Context(), 14*time.Second)
	defer cancelAlloc()
	var size int64
	var classes map[string]int64
	waitPackedCondition(t, allocCtx, func() bool {
		s := status(allocCtx)
		if !s.OrdinaryWALRetired || s.PackedRows != uint64(len(rows)) {
			return false
		}
		size, classes = packedAllocation(t, dir)
		return classes["wal"] == 0
	})
	cancelAlloc()
	if opts.automatic {
		limit := uint64(65536)
		if opts.measureOnly {
			limit = 0
		}
		checkPackedVmHWM(t, p, limit)
		p.stop(t)
		size, classes = packedAllocation(t, dir)
		du, err := exec.CommandContext(t.Context(), "du", "-s", "-B1", dir).Output()
		requireCheckpointOK(t, err)
		fields := strings.Fields(string(du))
		if len(fields) < 2 {
			t.Fatalf("unexpected du output: %q", du)
		}
		bytes, err := strconv.ParseInt(fields[0], 10, 64)
		requireCheckpointOK(t, err)
		if bytes != size {
			t.Fatalf("du reports %d bytes, stat breakdown totals %d", bytes, size)
		}
	}
	if opts.maxAllocated > 0 && size > opts.maxAllocated {
		t.Fatalf("allocated %d bytes by class: %v, limit %d", size, classes, opts.maxAllocated)
	}
	t.Logf("allocated %d bytes by class: %v", size, classes)
	if opts.firstBinary != "" {
		verifyPackedSegmentVersions(t, dir, []uint32{3, 6})
	}
	if opts.measureOnly {
		return size
	}
	checkWitnesses := func(ctx context.Context) {
		for _, witness := range opts.witnesses {
			params := url.Values{"start": {packedJourneyStart.Format(time.RFC3339)}, "end": {rows[len(rows)-1].TS.Add(time.Millisecond).Format(time.RFC3339Nano)}}
			_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+params.Encode()+"&class_uid=3002&"+witness.query, "", http.StatusOK)
			requireEventRows(t, strings.NewReader(string(body)), witness.row)
		}
	}
	var tail []store.Row
	var literalWitness []store.Row
	if !opts.automatic {
		checkWitnesses(t.Context())
		tail = opts.tail
		if tail == nil {
			late := store.Row{TS: rows[4].TS, Line: "late equal timestamp \t café \"cursor witness\" "}
			literalWitness = []store.Row{late, late}
			tail = append([]store.Row{rows[4]}, literalWitness...)
		}
		if opts.backup && opts.firstBinary != "" {
			client.expect(t, http.MethodPost, "/backups", `{"name":"snapshot"}`, http.StatusCreated)
			verifyPackedBackup(t, filepath.Join(backupDir, "snapshot"), rows, nil)
		}
		checkPackedVmHWM(t, p, 65536)
		client.expect(t, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, tail)), http.StatusNoContent)
		if opts.backup && opts.firstBinary == "" {
			client.expect(t, http.MethodPost, "/backups", `{"name":"suffix"}`, http.StatusCreated)
			verifyPackedBackup(t, filepath.Join(backupDir, "suffix"), rows, tail)
		}
		client.http.CloseIdleConnections()
		killErr := p.signalAndWait(t, syscall.SIGKILL, 4*time.Second)
		var exit *exec.ExitError
		if !errors.As(killErr, &exit) {
			t.Fatalf("expected SIGKILL: %v: %s", killErr, p.logs.String())
		}
		if code, ok := exit.Sys().(syscall.WaitStatus); !ok || !code.Signaled() || code.Signal() != syscall.SIGKILL {
			t.Fatalf("child exited without SIGKILL: %v", exit)
		}
	}
	restart, cancelRestart := context.WithTimeout(t.Context(), 8*time.Second)
	p = start(restart, executable)
	cancelRestart()
	readTimeout := 60 * time.Second
	if opts.automatic {
		readTimeout = 20 * time.Second
	}
	read, cancelRead := context.WithTimeout(t.Context(), readTimeout)
	defer cancelRead()
	if got := status(read); got.Rows != uint64(len(rows)) || got.PackedRows != got.Rows {
		t.Fatalf("restart status: %+v", got)
	}
	checkWitnesses(read)
	expected := append(slices.Clone(rows), tail...)
	slices.SortStableFunc(expected, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	params := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339)},
		"end":   {packedJourneyStart.Add(120 * time.Second).Format(time.RFC3339)},
		"limit": {"1000"},
		"page":  {"1"},
	}
	at := 0
	for {
		h, body := client.expectResponseContext(t, read, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		page, err := store.Decode(body)
		requireCheckpointOK(t, err)
		if len(page) == 0 || at+len(page) > len(expected) {
			t.Fatalf("unexpected page size %d at row %d of %d", len(page), at, len(expected))
		}
		for i, row := range page {
			if want := expected[at+i]; row != want {
				t.Fatalf("row %d = %+v, want %+v", at+i, row, want)
			}
		}
		at += len(page)
		next := h.Get("Bog-Next-Cursor")
		if next == "" {
			break
		}
		params.Del("page")
		params.Set("cursor", next)
	}
	if at != len(expected) {
		t.Fatalf("walked %d rows, want %d", at, len(expected))
	}
	if len(literalWitness) != 0 {
		params.Del("cursor")
		params.Set("contains", "café \"cursor witness\"")
		_, raw := client.expectResponseContext(t, read, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		match, err := store.Decode(raw)
		requireCheckpointOK(t, err)
		if !slices.Equal(match, literalWitness) {
			t.Fatalf("literal search = %+v", match)
		}
	}
	checkPackedVmHWM(t, p, 65536)
	client.http.CloseIdleConnections()
	if err := p.signalAndWait(t, syscall.SIGTERM, 5*time.Second); err != nil {
		t.Fatalf("shutdown after restart: %v: %s", err, p.logs.String())
	}
	return size
}

func verifyPackedSegmentVersions(t *testing.T, dir string, want []uint32) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, "bog-segment-*"))
	requireCheckpointOK(t, err)
	var versions []uint32
	for _, name := range names {
		if filepath.Ext(name) != "" {
			continue
		}
		f, err := os.Open(name)
		requireCheckpointOK(t, err)
		var version uint32
		requireCheckpointOK(t, errors.Join(binary.Read(f, binary.LittleEndian, &version), f.Close()))
		versions = append(versions, version)
	}
	slices.Sort(versions)
	if versions = slices.Compact(versions); !slices.Equal(versions, want) {
		t.Fatalf("mixed generation has block versions %v, want %v", versions, want)
	}
}

func verifyPackedBackup(t *testing.T, bundle string, rows, tail []store.Row) {
	t.Helper()
	ctx := t.Context()
	target := filepath.Join(t.TempDir(), "restored")
	requireCheckpointOK(t, backup.Restore(ctx, bundle, target))
	query := backup.Query{Start: packedJourneyStart, End: packedJourneyStart.Add(24 * time.Hour)}
	walk, err := backup.OpenReferenceWalk(ctx, target, query, 127)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, walk.Close()) }()
	want := make([]backup.Row, 0, len(rows)+len(tail))
	for _, batch := range [][]store.Row{rows, tail} {
		for _, row := range batch {
			want = append(want, backup.Row{Row: row, Ordinal: uint64(len(want))})
		}
	}
	slices.SortStableFunc(want, func(a, b backup.Row) int { return a.Row.TS.Compare(b.Row.TS) })
	for at := 0; ; {
		page, done, err := walk.NextPage(ctx)
		requireCheckpointOK(t, err)
		if len(page) > len(want)-at || !slices.Equal(page, want[at:at+len(page)]) {
			t.Fatalf("offline page at row %d differs from the append model", at)
		}
		at += len(page)
		if done {
			if at != len(want) {
				t.Fatalf("offline walk returned %d rows, want %d", at, len(want))
			}
			break
		}
	}
}

func waitPackedCondition(t *testing.T, ctx context.Context, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		if ready() {
			return
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
	t.Fatalf("checkpoint did not settle: %v", ctx.Err())
}

func packedAllocation(t *testing.T, dir string) (int64, map[string]int64) {
	t.Helper()
	classes := make(map[string]int64)
	var total int64
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		name := entry.Name()
		class := "other"
		switch {
		case strings.HasPrefix(path, filepath.Join(dir, ".bog-checkpoint-stage")+string(filepath.Separator)),
			strings.HasPrefix(name, ".bog-commit-"), strings.HasSuffix(name, ".events.tmp"), strings.HasSuffix(name, ".projected.tmp"):
			class = "staging"
		case entry.IsDir():
			class = "directories"
		case strings.HasSuffix(name, ".raw-index"):
			class = "raw indexes"
		case strings.HasSuffix(name, ".events"), strings.HasSuffix(name, ".projected"), strings.HasSuffix(name, ".event-directory"):
			class = "projections"
		case name == "bog.checkpoint", strings.HasPrefix(name, "bog-checkpoint-"):
			class = "manifest"
		case strings.HasPrefix(name, "bog-segment-"):
			class = "segments"
		case strings.HasPrefix(name, "bog.wal"), strings.HasPrefix(name, "bog-tail"), strings.Contains(name, "spool"):
			class = "wal"
		}
		bytes := info.Sys().(*syscall.Stat_t).Blocks * 512
		classes[class] += bytes
		total += bytes
		return nil
	})
	requireCheckpointOK(t, err)
	return total, classes
}

func checkPackedVmHWM(t *testing.T, p *child, limit uint64) {
	t.Helper()
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
	requireCheckpointOK(t, err)
	for line := range strings.SplitSeq(string(data), "\n") {
		value, ok := strings.CutPrefix(line, "VmHWM:")
		if !ok {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 2 || fields[1] != "kB" {
			t.Fatalf("unexpected VmHWM format: %q", line)
		}
		kib, err := strconv.ParseUint(fields[0], 10, 64)
		requireCheckpointOK(t, err)
		if kib == 0 || limit != 0 && kib > limit {
			t.Fatalf("peak resident memory = %d KiB", kib)
		}
		t.Logf("peak resident memory = %d KiB", kib)
		return
	}
	t.Fatal("missing VmHWM")
}
