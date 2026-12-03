package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestRetainedOrderedTailPrefix(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		sizes []int
		want  int
	}{
		{"exhausted", 3, []int{1, 1}, 2},
		{"row limit", 2, []int{1, 1, 1}, 2},
		{"byte limit", 3, []int{pageLineBytes, 0, 1}, 2},
		{"oversized first row", 3, []int{pageLineBytes + 1, 0}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var prefix tailPrefix
			for i, size := range tc.sizes {
				row := checkpoint.BlockRow{
					Row: store.Row{TS: packedJourneyStart, Line: strings.Repeat("x", size)}, Ordinal: uint64(i),
				}
				err := prefix.addOrdered(row, tc.limit)
				if i == tc.want {
					if err != io.EOF || !prefix.more || prefix.excluded.Ordinal != row.Ordinal || !prefix.excluded.Time.Equal(row.Row.TS) {
						t.Fatalf("first excluded row %d: %v, position %+v, more = %t", i, err, prefix.excluded, prefix.more)
					}
					break
				}
				requireCheckpointOK(t, err)
			}
			if len(prefix.rows) != tc.want || prefix.more != (tc.want < len(tc.sizes)) {
				t.Fatalf("prefix has %d rows, more = %t", len(prefix.rows), prefix.more)
			}
			for i, row := range prefix.rows {
				if row.Ordinal != uint64(i) || len(row.Row.Line) != tc.sizes[i] {
					t.Fatalf("prefix row %d: ordinal %d, line size %d", i, row.Ordinal, len(row.Row.Line))
				}
			}
		})
	}
}

func TestRetainedPagePositionAllocations(t *testing.T) {
	const limit = 1000
	var positions [limit]httpapi.PagePosition
	stamp := packedJourneyStart.Add(time.Nanosecond)
	allocated := testing.AllocsPerRun(10, func() {
		var page pagePositions
		for i := range positions {
			positions[i] = page.add(stamp, math.MaxUint64-uint64(i), limit-i)
		}
	})
	if allocated > 10 {
		t.Errorf("allocated %.0f times for %d page positions, want at most 10", allocated, limit)
	}
	for i, got := range positions {
		if want := pagePosition(stamp, math.MaxUint64-uint64(i)); got != want {
			t.Fatalf("position %d = %q, want %q", i, got, want)
		}
	}
}

func TestRetainedLocalPageBacking(t *testing.T) {
	const limit = 500 // The default HTTP query limit.
	for _, count := range []int{0, 3, limit, limit + 1} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			work := store.NewQueryWork(t.Context(), 1<<20)
			page, err := mergeLocalPage(limit, false, tailPrefix{}, work, func(visit func(checkpoint.BlockRow) error) error {
				for i := 0; i < count; i++ {
					row := checkpoint.BlockRow{Row: store.Row{TS: packedJourneyStart, Line: strconv.Itoa(i)}, Ordinal: uint64(i)}
					if err := visit(row); err != nil {
						return err
					}
				}
				return nil
			})
			requireCheckpointOK(t, err)
			if len(page.Rows) != min(count, limit) || page.More != (count > limit) || cap(page.Rows) > limit {
				t.Fatalf("rows %d capacity %d more %t", len(page.Rows), cap(page.Rows), page.More)
			}
			if count <= 3 && cap(page.Rows) > 8 {
				t.Fatalf("sparse page retained capacity %d", cap(page.Rows))
			}
			for i, row := range page.Rows {
				if row.Row.Line != strconv.Itoa(i) || row.Position != pagePosition(packedJourneyStart, uint64(i)) {
					t.Fatalf("row %d = %+v", i, row)
				}
			}
		})
	}
}

func TestRetainedEventPublicationAllocations(t *testing.T) {
	const (
		total        = 12_000
		maxAllocated = 140 << 20
	)
	s, err := openRetained(t.TempDir())
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, s.close(context.Background())) })
	const batchSize = 1000
	batch := make([]store.Row, batchSize)
	for first := 0; first < total; first += batchSize {
		for j := range batch {
			i := first + j
			batch[j] = store.Row{
				TS:   packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond),
				Line: retainedMemoryEventLine(i),
			}
		}
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, batch), batch))
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: total}))
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	if allocated > maxAllocated {
		t.Errorf("checkpoint publication and activation allocated %d bytes, want at most %d", allocated, maxAllocated)
	}
	t.Logf("checkpoint publication and activation allocated %d bytes", allocated)
	if s.current.EventSegments != 1 || s.current.PackedRows != total {
		t.Fatalf("expected one packed event segment covering %d rows, got %+v", total, s.current)
	}
}

func retainedMemoryEventLine(i int) string {
	return fmt.Sprintf("Jan  2 00:00:01 edge sshd[%d]: Accepted password for user%d from 192.0.2.%d port %d ssh2",
		i, i%67, 1+i%254, 2000+i)
}

func TestRetainedRuntimeMemory(t *testing.T) {
	const (
		total     = 200_000
		cutoff    = 100_000
		batchSize = 4_000
	)
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	t.Setenv("GOMEMLIMIT", "off") // Exercise the binary's default target.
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
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func() *child {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		p := startChild(t, binary, dir, addr.String(), "")
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(p *child) {
		client.http.CloseIdleConnections()
		p.stop(t)
	}
	// A repeated source line with a fresh timestamp models log bursts.
	// Timestamp ties straddle frame, checkpoint and page boundaries.
	lines := make([]string, 4096)
	for i := range lines {
		if i%4 == 0 {
			lines[i] = checkpointJourneyRow(i).Line
		} else {
			// Dense event segments exercise projection and posting growth
			// while the publisher still owns its checkpoint scratch.
			lines[i] = retainedMemoryEventLine(i)
		}
	}
	row := func(i int) store.Row {
		return store.Row{TS: packedJourneyStart.Add(time.Duration(i/3) * time.Millisecond), Line: lines[i%len(lines)]}
	}
	p := start()
	for _, bounds := range [][2]int{{0, cutoff}, {cutoff, total}} {
		func() {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			batch := make([]store.Row, batchSize)
			for i := bounds[0]; i < bounds[1]; i += batchSize {
				for j := range batch {
					batch[j] = row(i + j)
				}
				client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, batch)), http.StatusNoContent)
			}
			checkRetainedPeak(t, p, fmt.Sprintf("intake through %d", bounds[1]))
			path := "/_capacity/compaction?action=start&cutoff=" + strconv.Itoa(bounds[1])
			client.expectResponseContext(t, ctx, http.MethodPost, path, "", http.StatusOK)
			waitPackedCondition(t, ctx, func() bool {
				header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
				s := decodeCheckpointStatus(t, header, body)
				return s.Rows == uint64(bounds[1]) && s.OrdinaryWALRetired && s.PackedRows > 0
			})
			checkRetainedPeak(t, p, fmt.Sprintf("publication, activation and WAL retirement through %d", bounds[1]))
		}()
	}
	walk := func(p *child, phase string) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		params := url.Values{
			"start": {packedJourneyStart.Format(time.RFC3339)},
			"end":   {packedJourneyStart.Add(time.Minute * 2).Format(time.RFC3339)},
			"limit": {"800"},
			"page":  {"1"},
		}
		at := 0
		for {
			header, body := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
			page, err := store.Decode(body)
			requireCheckpointOK(t, err)
			if len(page) == 0 || at+len(page) > total {
				t.Fatalf("unexpected page of %d at row %d", len(page), at)
			}
			for _, got := range page {
				if want := row(at); got != want {
					t.Fatalf("row %d = %+v, want %+v", at, got, want)
				}
				at++
			}
			next := header.Get("Bog-Next-Cursor")
			if next == "" {
				break
			}
			params.Del("page")
			params.Set("cursor", next)
		}
		if at != total {
			t.Fatalf("walked %d rows, want %d", at, total)
		}
		checkRetainedPeak(t, p, phase)
	}
	walk(p, "first walk")
	stop(p)
	p = start()
	checkRetainedPeak(t, p, "restart validation")
	// Start immediately after readiness so the walk may overlap learner replay.
	walk(p, "restart walk and learner replay")
	stop(p)
}

func checkRetainedPeak(t *testing.T, p *child, phase string) {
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
			t.Fatalf("%s: invalid VmHWM %q", phase, line)
		}
		kib, err := strconv.ParseUint(fields[0], 10, 64)
		requireCheckpointOK(t, err)
		if kib == 0 || kib > 65_536 {
			t.Errorf("%s: peak RSS %d KiB, want 1–65536 KiB", phase, kib)
		}
		t.Logf("%s: peak RSS %d KiB", phase, kib)
		return
	}
	t.Fatalf("%s: missing VmHWM", phase)
}
