package main

import (
	"bufio"
	"context"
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

	"bog/internal/store"
)

var packedJourneyStart = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func TestPackedCheckpointAbruptRestart(t *testing.T) {
	rows := make([]store.Row, 4600)
	for i := range rows {
		line := fmt.Sprintf("café λ request=%06d pid=%d block=-9223372036854775808", i, 8000+i/30)
		if i%47 == 0 {
			line = fmt.Sprintf(" %x %s arbitrary\r\n\x00 ", i, strings.Repeat("λ", 620))
		}
		rows[i] = store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: line}
	}
	runPackedCheckpointWalk(t, rows, 128<<10)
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
	runPackedCheckpointWalk(t, rows, 1_354_971)
}

func runPackedCheckpointWalk(t *testing.T, rows []store.Row, maxAllocated int64) {
	t.Helper()
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	binary := filepath.Join(t.TempDir(), "bog")
	build, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(build, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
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
	start := func(ctx context.Context) *child {
		p := startChild(t, binary, dir, addr.String(), "")
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	status := func(ctx context.Context) checkpointStatus {
		header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, header, body)
	}

	boot, cancelBoot := context.WithTimeout(t.Context(), 8*time.Second)
	p := start(boot)
	cancelBoot()
	ingest, cancelIngest := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancelIngest()
	const batchSize = 1000
	cutoff := len(rows) / 2 / batchSize * batchSize
	if len(rows) == 200000 {
		cutoff = 106000
	}
	for _, bounds := range [][2]int{{0, cutoff}, {cutoff, len(rows)}} {
		for i := bounds[0]; i < bounds[1]; {
			end := min(i+batchSize, bounds[1])
			payload := encodeCheckpointBatch(t, rows[i:end])
			client.expectResponseContext(t, ingest, http.MethodPost, "/ingest", string(payload), http.StatusNoContent)
			i = end
		}
		publish, cancel := context.WithTimeout(t.Context(), 25*time.Second)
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
	if size > maxAllocated {
		t.Fatalf("allocated %d bytes by class: %v, limit %d", size, classes, maxAllocated)
	}
	t.Logf("allocated %d bytes by class: %v", size, classes)
	cancelAlloc()

	late := store.Row{TS: rows[4].TS, Line: "late equal timestamp \t café \"cursor witness\" "}
	client.expect(t, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, []store.Row{late})), http.StatusNoContent)
	checkPackedVmHWM(t, p)
	client.http.CloseIdleConnections()
	killErr := p.signalAndWait(t, syscall.SIGKILL, 5*time.Second)
	var exit *exec.ExitError
	if !errors.As(killErr, &exit) {
		t.Fatalf("expected SIGKILL: %v: %s", killErr, p.logs.String())
	}
	if code, ok := exit.Sys().(syscall.WaitStatus); !ok || !code.Signaled() || code.Signal() != syscall.SIGKILL {
		t.Fatalf("child exited without SIGKILL: %v", exit)
	}

	read, cancelRead := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancelRead()
	p = start(read)
	if got := status(read); got.Rows != uint64(len(rows)) || got.PackedRows != got.Rows {
		t.Fatalf("restart status: %+v", got)
	}
	expected := append(slices.Clone(rows), late)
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
	if !slices.Equal(match, []store.Row{late}) {
		t.Fatalf("literal search = %+v", match)
	}
	checkPackedVmHWM(t, p)
	client.http.CloseIdleConnections()
	if err := p.signalAndWait(t, syscall.SIGTERM, 5*time.Second); err != nil {
		t.Fatalf("shutdown after restart: %v: %s", err, p.logs.String())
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
		class := "metadata"
		switch {
		case entry.IsDir():
			class = "directories"
		case strings.HasSuffix(name, ".events"), strings.HasSuffix(name, ".projected"):
			class = "projections"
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

func checkPackedVmHWM(t *testing.T, p *child) {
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
		if kib == 0 || kib > 384<<10 {
			t.Fatalf("peak resident memory = %d KiB", kib)
		}
		t.Logf("peak resident memory = %d KiB", kib)
		return
	}
	t.Fatal("missing VmHWM")
}
