package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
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
	rows := packedCrashRows()
	witnesses := addPackedSSHWitnesses(rows)
	runPackedCheckpointWalk(t, rows, packedWalkOptions{firstBinary: baseline, witnesses: witnesses, backup: true})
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

// This developer fixture mirrors the published scale and timestamp distribution.
// Its independently generated values stress both correlated and high-entropy
// columns. The same rows and filesystem are used for the optional v7.0.0 run.
func TestPackedCheckpointAllocatedBudget(t *testing.T) {
	if os.Getenv("BOG_PACKED_BUDGET_CHECK") != "1" {
		t.Skip("set BOG_PACKED_BUDGET_CHECK=1 to measure the 200,000-row fixture")
	}
	rows := make([]store.Row, 200_000)
	hash := func(i int) uint32 {
		sum := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
		return binary.BigEndian.Uint32(sum[:4])
	}
	ip := func(value uint32) string {
		return fmt.Sprintf("%d.%d.%d.%d", byte(value>>24), byte(value>>16), byte(value>>8), byte(value))
	}
	for i := range rows {
		a, b := hash(i), hash(i+len(rows))
		var line string
		switch i % 8 {
		case 0:
			line = fmt.Sprintf("Jan  2 00:00:01 ssh01 sshd[%d]: Accepted publickey for alice from %s port %d ssh2: RSA SHA256:%08x%08x", i, ip(a), 1024+b%64512, a, b)
		case 1:
			line = fmt.Sprintf("Jan  2 00:00:01 ssh02 sshd[%d]: Failed password for invalid user bob from %s port %d ssh2", i, ip(b), 1024+a%64512)
		case 2, 3:
			line = fmt.Sprintf(`%s - - [02/Jan/2026:00:00:01 +0000] "GET /app?id=%08x%08x HTTP/1.1" 200 %d`, ip(a), a, b, b%4096)
		case 4:
			line = fmt.Sprintf("Jan  2 00:00:01 node kernel: audit(%d): src=%s dst=%s id=%08X%08x", 100000+i, ip(a), ip(b), a, b)
		case 5:
			line = fmt.Sprintf("WARN request=%08x from=%s dst=%s count=%05d", a, ip(a), ip(b), i%32)
		default:
			line = fmt.Sprintf("INFO BlockReceiver: block=blk_-%d to=%s from=%s bytes=%d", uint64(a)<<32|uint64(b), ip(a), ip(b), b%4096)
		}
		rows[i] = store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: line}
	}
	witnesses := addPackedSSHWitnesses(rows)
	size := runPackedCheckpointWalk(t, rows, packedWalkOptions{maxAllocated: 3_500_000, witnesses: witnesses})
	if baseline := os.Getenv("BOG_PACKED_BASELINE"); baseline != "" {
		old := runPackedCheckpointWalk(t, rows, packedWalkOptions{binary: baseline, measureOnly: true})
		if 2*size >= old {
			t.Fatalf("v4 allocated %d bytes, want less than half of v7.0.0's %d bytes", size, old)
		}
	}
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
	witnesses    []packedSSHWitness
}

func runPackedCheckpointWalk(t *testing.T, rows []store.Row, opts packedWalkOptions) int64 {
	t.Helper()
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	binary := opts.binary
	if binary == "" {
		binary = filepath.Join(t.TempDir(), "bog")
		build, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
		out, err := exec.CommandContext(build, "go", "build", "-o", binary, ".").CombinedOutput()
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
	status := func(ctx context.Context) checkpointStatus {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, header, body)
	}

	boot, cancelBoot := context.WithTimeout(t.Context(), 8*time.Second)
	first := binary
	if opts.firstBinary != "" {
		first = opts.firstBinary
	}
	p := start(boot, first)
	cancelBoot()
	ingest, cancelIngest := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancelIngest()
	const batchSize = 1000
	cutoff := len(rows) / 2 / batchSize * batchSize
	if len(rows) == 200000 {
		cutoff = 106000
	}
	for _, bounds := range [][2]int{{0, cutoff}, {cutoff, len(rows)}} {
		if bounds[0] != 0 && opts.firstBinary != "" {
			p.stop(t)
			restart, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			p = start(restart, binary)
			cancel()
		}
		for i := bounds[0]; i < bounds[1]; {
			end := min(i+batchSize, bounds[1])
			payload := encodeCheckpointBatch(t, rows[i:end])
			client.expectResponseContext(t, ingest, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
			i = end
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

	allocCtx, cancelAlloc := context.WithTimeout(t.Context(), 4*time.Second)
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
	if opts.maxAllocated > 0 && size > opts.maxAllocated {
		t.Fatalf("allocated %d bytes by class: %v, limit %d", size, classes, opts.maxAllocated)
	}
	t.Logf("allocated %d bytes by class: %v", size, classes)
	cancelAlloc()
	if opts.firstBinary != "" {
		verifyPackedSegmentVersions(t, dir)
	}
	if opts.measureOnly {
		checkPackedVmHWM(t, p, 0)
		p.stop(t)
		return size
	}
	checkWitnesses := func(ctx context.Context) {
		for _, witness := range opts.witnesses {
			params := url.Values{"start": {packedJourneyStart.Format(time.RFC3339)}, "end": {packedJourneyStart.Add(16 * time.Millisecond).Format(time.RFC3339Nano)}}
			_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+params.Encode()+"&class_uid=3002&"+witness.query, "", http.StatusOK)
			requireEventRows(t, strings.NewReader(string(body)), witness.row)
		}
	}
	checkWitnesses(t.Context())

	late := store.Row{TS: rows[4].TS, Line: "late equal timestamp \t café \"cursor witness\" "}
	tail := []store.Row{rows[4], late, late}
	client.expect(t, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, tail)), http.StatusNoContent)
	checkPackedVmHWM(t, p, 65536)
	if opts.backup {
		client.expect(t, http.MethodPost, "/backups", `{"name":"snapshot"}`, http.StatusCreated)
		verifyPackedBackup(t, filepath.Join(backupDir, "snapshot"), rows, tail)
	}
	client.http.CloseIdleConnections()
	killErr := p.signalAndWait(t, syscall.SIGKILL, 5*time.Second)
	var exit *exec.ExitError
	if !errors.As(killErr, &exit) {
		t.Fatalf("expected SIGKILL: %v: %s", killErr, p.logs.String())
	}
	if code, ok := exit.Sys().(syscall.WaitStatus); !ok || !code.Signaled() || code.Signal() != syscall.SIGKILL {
		t.Fatalf("child exited without SIGKILL: %v", exit)
	}

	read, cancelRead := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancelRead()
	p = start(read, binary)
	if got := status(read); got.Rows != uint64(len(rows)) || got.PackedRows != got.Rows {
		t.Fatalf("restart status: %+v", got)
	}
	checkWitnesses(read)
	expected := append(slices.Clone(rows), tail...)
	slices.SortStableFunc(expected, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	params := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339)},
		"end":   {packedJourneyStart.Add(24 * time.Hour).Format(time.RFC3339)},
		"limit": {"800"},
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
	params.Del("cursor")
	params.Set("contains", "café \"cursor witness\"")
	_, raw := client.expectResponseContext(t, read, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
	match, err := store.Decode(raw)
	requireCheckpointOK(t, err)
	if !slices.Equal(match, []store.Row{late, late}) {
		t.Fatalf("literal search = %+v", match)
	}
	checkPackedVmHWM(t, p, 65536)
	client.http.CloseIdleConnections()
	if err := p.signalAndWait(t, syscall.SIGTERM, 5*time.Second); err != nil {
		t.Fatalf("shutdown after restart: %v: %s", err, p.logs.String())
	}
	return size
}

func verifyPackedSegmentVersions(t *testing.T, dir string) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, "bog-segment-*"))
	requireCheckpointOK(t, err)
	var versions []uint32
	for _, name := range names {
		if strings.HasSuffix(name, ".events") || strings.HasSuffix(name, ".projected") {
			continue
		}
		f, err := os.Open(name)
		requireCheckpointOK(t, err)
		var version uint32
		requireCheckpointOK(t, errors.Join(binary.Read(f, binary.LittleEndian, &version), f.Close()))
		versions = append(versions, version)
	}
	slices.Sort(versions)
	if !slices.Equal(versions, []uint32{3, 4}) {
		t.Fatalf("mixed generation has block versions %v, want v3 and v4", versions)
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
	err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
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
		case entry.IsDir():
			class = "directories"
		case strings.HasSuffix(name, ".events"), strings.HasSuffix(name, ".projected"):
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
