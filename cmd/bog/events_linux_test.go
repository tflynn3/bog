package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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

	"bog/internal/backup"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

const eventURL = "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:05:00Z&class_uid=4002&http_request.url.path=/target&limit=10"

var eventEpoch = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func eventTestRow(i int, path string) store.Row {
	ts := eventEpoch.Add(time.Duration(i) * time.Second)
	method, status := "GET", 200
	if i%2 != 0 {
		method, status = "POST", 404
	}
	line := fmt.Sprintf(`192.0.2.%d - - [%s] "%s %s HTTP/1.1" %d %d`,
		1+i%200, ts.Format("02/Jan/2006:15:04:05 -0700"), method, path, status, 100+i)
	return store.Row{TS: ts, Line: line}
}

func eventRequest(t *testing.T, h http.Handler, method, path string, rows ...store.Row) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, &body))
	return w
}

func eventServer(t *testing.T, dir string, work uint64) (*retained, http.Handler) {
	t.Helper()
	return eventServerWithControl(t, dir, work, false)
}

func eventServerWithControl(t *testing.T, dir string, work uint64, capacity bool) (*retained, http.Handler) {
	t.Helper()
	s, err := openRetained(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.close(ctx); err != nil {
			t.Error(err)
		}
	})
	probe, err := s.root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	h, api := newReadyHandler(ctx, config{maxResponseBytes: 32 << 20, queryConcurrency: 2, queryWorkBudget: work}, s, probe, capacity)
	t.Cleanup(func() {
		cancel()
		ctx, cancelClose := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelClose()
		if err := errors.Join(api.Close(ctx), probe.Close()); err != nil {
			t.Error(err)
		}
	})
	return s, h
}

func TestFullDiskEventIndexRestart(t *testing.T) {
	mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
	if mount == "" {
		t.Skip("requires a dedicated tmpfs via SLIPWAY_PARAM_ENOSPC_MOUNT")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	const tmpfsMagic = 0x01021994
	if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (256<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
		t.Fatalf("want an empty dedicated tmpfs of at most 256 MiB: %+v", fs)
	}
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	for _, layout := range []string{"ordinary", "selected"} {
		t.Run(layout, func(t *testing.T) {
			dir, filler := eventTestDiskPaths(t, mount)
			seed := []store.Row{
				eventTestRow(1, "/target"),
				{TS: eventEpoch.Add(2 * time.Second), Line: "Jan 2 00:00:02 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2"},
				eventTestRow(2, "/target"),
				{TS: eventEpoch.Add(3 * time.Second), Line: "raw application log"},
			}
			reposted := eventTestRow(4, "/target")
			const bounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"
			urls := []string{"/events?" + bounds + "&class_uid=3002", eventURL}
			request := func(t *testing.T, h http.Handler, method, path string, status int, rows ...store.Row) string {
				t.Helper()
				w := eventRequest(t, h, method, path, rows...)
				if w.Code != status {
					t.Fatalf("%s %s = %d %q, want %d", method, path, w.Code, w.Body, status)
				}
				return w.Body.String()
			}
			checkRaw := func(t *testing.T, h http.Handler, want []store.Row) {
				t.Helper()
				body := request(t, h, http.MethodGet, "/query?"+bounds, http.StatusOK)
				requireRawEventRows(t, strings.NewReader(body), want)
			}
			const pagePath = "/query?" + bounds + "&limit=1"
			checkPage := func(t *testing.T, h http.Handler, paging string, want store.Row) string {
				t.Helper()
				w := eventRequest(t, h, http.MethodGet, pagePath+paging)
				if w.Code != http.StatusOK {
					t.Fatalf("raw page for %q = %d: %s", want.Line, w.Code, w.Body)
				}
				requireRawEventRows(t, w.Body, []store.Row{want})
				return w.Header().Get("Bog-Next-Cursor")
			}
			var marker, tail string
			var savedEvents [2]string
			if !t.Run("acknowledge", func(t *testing.T) {
				s, h := eventServer(t, dir, 1<<20)
				request(t, h, http.MethodPost, "/ingest", http.StatusNoContent, seed[:1]...)
				if layout == "selected" {
					if err := s.compact(t.Context(), compactionJob{cutoff: 1}); err != nil {
						t.Fatal(err)
					}
				}
				request(t, h, http.MethodPost, "/ingest", http.StatusNoContent, seed[1:]...)
				for i, url := range urls {
					savedEvents[i] = request(t, h, http.MethodGet, url, http.StatusOK)
					if savedEvents[i] == "" {
						t.Fatalf("%s returned no seed events", url)
					}
				}
				marker, tail = "bog.commit", "bog.wal"
				if layout == "selected" {
					a, err := s.wal.ReadAuthority()
					if err != nil {
						t.Fatal(err)
					}
					marker, tail = wal.AuthorityName, a.Tail
				}
			}) {
				return
			}
			read := func(t *testing.T, name string) []byte {
				t.Helper()
				b, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			savedMarker, savedTail := read(t, marker), read(t, tail)
			requireHistoryPinCount(t, dir, 0)
			fillEventTestDisk(t, filler)
			if !t.Run("shutdown while full", func(t *testing.T) {
				s, h := eventServer(t, dir, 1<<20)
				requireEventTestFreeBlocks(t, dir, 0)
				requireHistoryPinCount(t, dir, 0)
				checkPublicationExclusion(t, dir, true)
				if token := checkPage(t, h, "&page=1", seed[0]); token == "" {
					t.Fatal("full-disk query did not issue a cursor")
				}
				if err := s.close(t.Context()); err == nil {
					t.Fatal("storage closed with an active cursor")
				}
				reader, err := s.catalog.AcquireCurrent()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := reader.Close(); err != nil {
						t.Error(err)
					}
				})
				if err := s.catalog.Close(); err != nil {
					t.Fatal(err)
				}
				checkPublicationExclusion(t, dir, true)
			}) {
				return
			}
			requireEventTestFreeBlocks(t, dir, 0)
			checkPublicationExclusion(t, dir, false)
			requireHistoryPinCount(t, dir, 0)
			if !t.Run("full disk", func(t *testing.T) {
				s, h := eventServerWithControl(t, dir, 1<<20, true)
				s.startMaintenance(true)
				t.Cleanup(s.stopMaintenance)
				requireEventTestFreeBlocks(t, dir, 0)
				requireHistoryPinCount(t, dir, 0)
				request(t, h, http.MethodGet, "/healthz", http.StatusOK)
				for _, url := range urls {
					if got := request(t, h, http.MethodGet, url, http.StatusServiceUnavailable); got != "event index unavailable\n" {
						t.Fatalf("%s body = %q", url, got)
					}
				}
				checkRaw(t, h, seed)
				firstCursor := checkPage(t, h, "&page=1", seed[0])
				cursor := firstCursor
				for _, row := range seed[1:] {
					if cursor == "" {
						t.Fatal("raw walk ended before the committed suffix was exhausted")
					}
					cursor = checkPage(t, h, "&cursor="+url.QueryEscape(cursor), row)
				}
				if cursor != "" {
					t.Fatal("raw walk continued beyond the committed suffix")
				}
				outcome := s.LastCommitOutcome()
				if got := request(t, h, http.MethodPost, "/ingest", http.StatusServiceUnavailable, reposted); got != "disk full\n" {
					t.Fatalf("ingest body = %q", got)
				}
				if got := request(t, h, http.MethodPost, "/_capacity/compaction?action=start&cutoff=4", http.StatusServiceUnavailable); got != "compaction unavailable\n" {
					t.Fatalf("compaction body = %q", got)
				}
				if err := s.compact(t.Context(), compactionJob{cutoff: 4}); !errors.Is(err, errCompactionUnavailable) {
					t.Fatalf("checkpoint advancement = %v", err)
				}
				if s.LastCommitOutcome() != outcome || !bytes.Equal(read(t, marker), savedMarker) || !bytes.Equal(read(t, tail), savedTail) {
					t.Fatal("refused work changed commit diagnostics, marker, or tail")
				}
				capture, err := s.wal.Capture(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				ordinal := capture.NextOrdinal()
				if err := capture.Release(); err != nil {
					t.Fatal(err)
				}
				if ordinal != uint64(len(seed)) {
					t.Fatalf("next ordinal = %d, want %d", ordinal, len(seed))
				}
				requireEventTestFreeBlocks(t, dir, 0)
				checkRaw(t, h, seed)
				if err := os.Remove(filler); err != nil {
					t.Fatal(err)
				}
				waitEventIndexRecovery(t, s)
				requireHistoryPinCount(t, dir, 1)
				checkPublicationExclusion(t, dir, false)
				requireHistoryPinCount(t, dir, 1)
				for i, url := range urls {
					if got := request(t, h, http.MethodGet, url, http.StatusOK); got != savedEvents[i] {
						t.Fatalf("%s after live recovery = %q, want %q", url, got, savedEvents[i])
					}
				}
				request(t, h, http.MethodPost, "/ingest", http.StatusNoContent, reposted)
				checkPage(t, h, "&cursor="+url.QueryEscape(firstCursor), seed[1])
				checkRaw(t, h, append(seed, reposted))
				request(t, h, http.MethodPost, "/_capacity/compaction?action=start&cutoff=4", http.StatusOK)
			}) {
				return
			}
			t.Run("restart with space", func(t *testing.T) {
				_, h := eventServer(t, dir, 1<<20)
				checkRaw(t, h, append(seed, reposted))
			})
		})
	}
	t.Run("default command", func(t *testing.T) {
		testLiveEventIndexRecovery(t, binary, mount)
	})
	t.Run("defer selected predecessor cleanup", func(t *testing.T) {
		testFullDiskPredecessor(t, mount)
	})
	t.Run("defer ordinary checkpoint migration", func(t *testing.T) {
		testFullDiskOrdinaryMigration(t, mount)
	})
}

func eventTestDiskPaths(t *testing.T, mount string) (dir, filler string) {
	t.Helper()
	base, err := os.MkdirTemp(mount, "event-index-restart-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Error(err)
		}
	})
	dir = filepath.Join(base, "data")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir, filepath.Join(base, "fill")
}

func waitEventIndexRecovery(t *testing.T, s *retained) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for s.EventAvailability() != nil {
		select {
		case err := <-s.fatal:
			t.Fatal(err)
		case <-deadline.C:
			t.Fatal("event index did not recover")
		case <-tick.C:
		}
	}
}

func testFullDiskPredecessor(t *testing.T, mount string) {
	t.Helper()
	dir, filler := eventTestDiskPaths(t, mount)
	var predecessor string
	if !t.Run("leave predecessor on disk", func(t *testing.T) {
		s, err := openRetained(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			// Leave the predecessor for startup recovery, with every pin
			// cleanly released and no storage operations left in flight.
			if err := errors.Join(s.catalog.Close(), s.wal.Close()); err != nil {
				t.Error(err)
			}
		})
		for i := 1; i <= 3; i++ {
			row := eventTestRow(i, "/target")
			payload, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Append(append(payload, '\n'), []store.Row{row}); err != nil {
				t.Fatal(err)
			}
			if i < 3 {
				if err := s.compact(t.Context(), compactionJob{cutoff: uint64(i)}); err != nil {
					t.Fatal(err)
				}
				if i == 1 {
					predecessor = filepath.Join(dir, s.manifest)
				}
			}
		}
		if err := errors.Join(s.recoverOrdinaryRetirement(false), s.wal.RecoverTails()); err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}
	requireHistoryPinCount(t, dir, 0)
	fillEventTestDisk(t, filler)
	s, _ := eventServer(t, dir, 1<<20)
	requireEventTestFreeBlocks(t, dir, 0)
	if _, err := os.Stat(predecessor); err != nil {
		t.Fatalf("predecessor removed before pin handoff: %v", err)
	}
	s.startMaintenance(true)
	t.Cleanup(s.stopMaintenance)
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	waitEventIndexRecovery(t, s)
	if _, err := os.Stat(predecessor); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("predecessor survived pin handoff and cleanup: %v", err)
	}
}

func testFullDiskOrdinaryMigration(t *testing.T, mount string) {
	t.Helper()
	dir, filler := eventTestDiskPaths(t, mount)
	want := eventTestRow(3, "/target")
	if !t.Run("acknowledge ordinary WAL above checkpoint threshold", func(t *testing.T) {
		s, h := eventServer(t, dir, 1<<20)
		// Backfill across frames to use the lower, unordered suffix threshold.
		line := strings.Repeat("x", unorderedCheckpointBytes/2)
		for _, row := range []store.Row{
			{TS: eventEpoch.Add(2 * time.Second), Line: line},
			{TS: eventEpoch.Add(time.Second), Line: line},
			want,
		} {
			w := eventRequest(t, h, http.MethodPost, "/ingest", row)
			if w.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d: %s", w.Code, w.Body)
			}
		}
		c, err := s.wal.Capture(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		due := checkpointDue(c, 8, false)
		grouped := checkpointDue(c, 8, true)
		if err := c.Release(); err != nil {
			t.Fatal(err)
		}
		if !due || grouped {
			t.Fatalf("small unordered WAL checkpoint thresholds: recovery=%t interactive=%t", due, grouped)
		}
	}) {
		return
	}
	fillEventTestDisk(t, filler)
	s, h := eventServer(t, dir, 1<<20)
	requireEventTestFreeBlocks(t, dir, 0)
	if s.manifest != ordinaryManifest {
		t.Fatalf("full-disk startup selected %q", s.manifest)
	}
	w := eventRequest(t, h, http.MethodGet, "/query?start=2026-01-02T00:00:03Z&end=2026-01-02T00:00:04Z&limit=1")
	if w.Code != http.StatusOK {
		t.Fatalf("query = %d: %s", w.Code, w.Body)
	}
	requireRawEventRows(t, w.Body, []store.Row{want})
}

func fillEventTestDisk(t *testing.T, filler string) {
	t.Helper()
	var fs syscall.Statfs_t
	if err := syscall.Statfs(filepath.Dir(filler), &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Bavail == 0 {
		t.Fatal("tmpfs already full")
	}
	f, err := os.OpenFile(filler, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	allocErr := syscall.Fallocate(int(f.Fd()), 0, 0, int64(fs.Bavail)*int64(fs.Frsize))
	if err := errors.Join(allocErr, f.Close()); err != nil {
		t.Fatalf("fill tmpfs: %v", err)
	}
	requireEventTestFreeBlocks(t, filepath.Dir(filler), 0)
}

func requireEventTestFreeBlocks(t *testing.T, dir string, want uint64) int64 {
	t.Helper()
	var fs syscall.Statfs_t
	if err := syscall.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Bavail != want {
		t.Fatalf("available tmpfs blocks = %d, want %d", fs.Bavail, want)
	}
	return int64(fs.Frsize)
}

func requireHistoryPinCount(t *testing.T, dir string, want int) {
	t.Helper()
	pins, err := filepath.Glob(filepath.Join(dir, ".bog-history-pin-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(pins) != want {
		t.Fatalf("history pin records = %v, want %d", pins, want)
	}
}

func checkPublicationExclusion(t *testing.T, dir string, blocked bool) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestStartupPinReclaimerProcess$")
	cmd.Env = append(os.Environ(), "BOG_TEST_RECLAIM_DIR="+dir, fmt.Sprintf("BOG_TEST_RECLAIM_BLOCKED=%t", blocked))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("cross-process pin recovery (blocked=%t): %v\n%s", blocked, err, out)
	}
}

func TestStartupPinReclaimerProcess(t *testing.T) {
	path := os.Getenv("BOG_TEST_RECLAIM_DIR")
	if path == "" {
		t.Skip("subprocess helper")
	}
	dir, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := dir.Close(); err != nil {
			t.Error(err)
		}
	}()
	err = history.RecoverPins(t.Context(), dir)
	if os.Getenv("BOG_TEST_RECLAIM_BLOCKED") == "true" {
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatalf("pin recovery = %v, want publication lock contention", err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
}

func testLiveEventIndexRecovery(t *testing.T, binary, mount string) {
	t.Helper()
	dir, filler := eventTestDiskPaths(t, mount)
	probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().(*net.TCPAddr)
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	client := newServiceClient(addr.String())
	client.http.Timeout = 2 * time.Second
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, dir, addr.String(), "")
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
		}
	}

	const seedCount = 1500
	const rowBytes = 192
	const bounds = "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:25:01Z"
	classes := []int{4002, 3002}
	indexed := make([][]store.Row, len(classes))
	rows := make([]store.Row, seedCount+1)
	seed := make([]byte, 0, seedCount*rowBytes)
	var next []byte
	for i := range rows {
		ts := eventEpoch.Add(time.Duration(i) * time.Second)
		clock, k := ts.Format("15:04:05"), i/3
		n, d, a := 1000+k, k%10, 100+k%100
		var line string
		switch i % 3 {
		case 0:
			line = fmt.Sprintf(`192.0.2.%d - - [02/Jan/2026:%s +0000] "GET /items/%d?id=%d HTTP/1.1" 200 123`, a, clock, d, n)
		case 1:
			line = fmt.Sprintf("Jan  2 %s host sshd[%d]: Failed password for user%d from 198.51.100.%d port %d ssh2", clock, n, d, a, 20000+k)
		case 2:
			line = fmt.Sprintf("worker INFO job=%d queue=q%d latency_ms=%d", n, d, a)
		}
		rows[i] = store.Row{TS: ts, Line: line}
		dst := &seed
		if i == seedCount {
			dst = &next
		} else if kind := i % 3; kind < len(classes) {
			indexed[kind] = append(indexed[kind], rows[i])
		}
		b, err := json.Marshal(rows[i])
		if err != nil {
			t.Fatal(err)
		}
		if len(b) >= rowBytes {
			t.Fatalf("row %d exceeds the fixture width: %d bytes", i, len(b))
		}
		*dst = append(*dst, b...)
		*dst = append(*dst, strings.Repeat(" ", rowBytes-1-len(b))...)
		*dst = append(*dst, '\n')
	}
	initial := start()
	client.expect(t, http.MethodPost, "/ingest", string(seed), http.StatusNoContent)
	stop(initial)

	fillEventTestDisk(t, filler)
	p := start()
	blockSize := requireEventTestFreeBlocks(t, dir, 0)
	checkRecovery := func(writes httpapi.WriteStatus, available uint64) {
		t.Helper()
		assertServiceReadiness(t, client.expect(t, http.MethodGet, "/ready", "", http.StatusServiceUnavailable), false, "event_index_recovering", "")
		status := readDatabaseStatus(t, client)
		if status.WriteStatus != writes || status.EventSearchStatus != httpapi.EventSearchRecovering ||
			status.FilesystemAvailableBytes == nil || *status.FilesystemAvailableBytes != available {
			t.Fatalf("/statusz = %+v, want %s and recovering with %d available bytes", status, writes, available)
		}
	}
	checkRecovery(httpapi.WriteDiskFull, 0)
	page := client.expect(t, http.MethodGet, "/", "", http.StatusOK)
	if got := browserStatusField(t, page, "event-search-status"); got != "Event index recovering. Raw search is available." {
		t.Fatalf("initial event search status = %q", got)
	}
	walkRaw := func(want []store.Row) {
		t.Helper()
		const limit = 750
		const path = "/query" + bounds + "&limit=750"
		paging := "&page=1"
		for start := 0; start < len(want); start += limit {
			end := min(start+limit, len(want))
			headers, body := client.expectResponse(t, http.MethodGet, path+paging, "", http.StatusOK)
			requireRawEventRows(t, bytes.NewReader(body), want[start:end])
			cursor := headers.Get("Bog-Next-Cursor")
			if (cursor != "") != (end < len(want)) {
				t.Fatalf("raw cursor after row %d of %d = %q", end, len(want), cursor)
			}
			paging = "&cursor=" + url.QueryEscape(cursor)
		}
	}
	eventPath := func(class int) string { return "/events" + bounds + "&limit=1000&class_uid=" + fmt.Sprint(class) }
	checkRefusals := func() {
		t.Helper()
		for _, class := range classes {
			if got := client.expect(t, http.MethodGet, eventPath(class), "", http.StatusServiceUnavailable); string(got) != "event index unavailable\n" {
				t.Fatalf("class %d during recovery: %q", class, got)
			}
		}
		if got := client.expect(t, http.MethodPost, "/ingest", string(next), http.StatusServiceUnavailable); string(got) != "disk full\n" {
			t.Fatalf("ingest during recovery: %q", got)
		}
	}
	walkRaw(rows[:seedCount])
	checkRefusals()

	info, err := os.Stat(filler)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filler, info.Size()-2*blockSize); err != nil {
		t.Fatal(err)
	}
	// Span the periodic readiness sample and several maintenance ticks.
	tick := time.NewTicker(maintenanceInterval)
	defer tick.Stop()
	for range 5 {
		<-tick.C
		checkRecovery(httpapi.WriteNotReady, uint64(2*blockSize))
		requireHistoryPinCount(t, dir, 0)
	}
	checkPublicationExclusion(t, dir, true)
	client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
	checkRefusals()
	walkRaw(rows[:seedCount])
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	client.waitReady(t, p)
	status := readDatabaseStatus(t, client)
	if status.WriteStatus != httpapi.WriteReady || status.EventSearchStatus != httpapi.EventSearchReady {
		t.Fatalf("/statusz after recovery = %+v", status)
	}
	for i, class := range classes {
		body := client.expect(t, http.MethodGet, eventPath(class), "", http.StatusOK)
		requireEventRows(t, bytes.NewReader(body), indexed[i]...)
	}
	client.expect(t, http.MethodPost, "/ingest", string(next), http.StatusNoContent)
	body := client.expect(t, http.MethodGet, "/query?start=2026-01-02T00:25:00Z&end=2026-01-02T00:25:01Z", "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), rows[seedCount:])
	body = client.expect(t, http.MethodGet, eventPath(4002), "", http.StatusOK)
	requireEventRows(t, bytes.NewReader(body), append(indexed[0], rows[seedCount])...)
	err = p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("SIGKILL: %v: %s", err, p.logs.String())
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("SIGKILL: %v: %s", err, p.logs.String())
	}
	p = start()
	walkRaw(rows)
	stop(p)
}

func requireRawEventRows(t *testing.T, body io.Reader, want []store.Row) {
	t.Helper()
	dec := json.NewDecoder(body)
	for i, row := range want {
		var got store.Row
		if err := dec.Decode(&got); err != nil || got != row {
			t.Fatalf("raw row %d = %+v, %v, want %+v", i, got, err, row)
		}
	}
	if err := dec.Decode(new(store.Row)); err != io.EOF {
		t.Fatalf("raw query after %d rows: want EOF, got %v", len(want), err)
	}
}

func requireEvents(t *testing.T, w *httptest.ResponseRecorder, want ...store.Row) {
	t.Helper()
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/x-ndjson" ||
		w.Header().Get("Bog-Next-Cursor") != "" {
		t.Fatalf("events = %d %v %q", w.Code, w.Header(), w.Body)
	}
	requireEventRows(t, w.Body, want...)
}

func requireEventRows(t *testing.T, body io.Reader, want ...store.Row) {
	t.Helper()
	dec := json.NewDecoder(body)
	for i, row := range want {
		var got struct {
			TS    time.Time
			Line  string
			Event struct {
				ClassUID int `json:"class_uid"`
				Activity int `json:"activity_id"`
				Status   int `json:"status_id"`
				Actor    struct{ User struct{ UID string } }
				User     struct{ UID, Name string }
				Process  struct {
					CommandLine string `json:"cmd_line"`
				}
				Source struct {
					IP string
				} `json:"src_endpoint"`
				Request struct {
					Method string `json:"http_method"`
					URL    struct{ Path string }
				} `json:"http_request"`
				Response struct{ Code int } `json:"http_response"`
			}
		}
		if err := dec.Decode(&got); err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		e, ok := ingest.ProjectEvent(row.Line)
		if !ok || !got.TS.Equal(row.TS) || got.Line != row.Line || got.Event.ClassUID != e.ClassUID ||
			got.Event.Source.IP != e.SourceIP || got.Event.Request.Method != e.Method ||
			got.Event.Request.URL.Path != e.Path || got.Event.Response.Code != e.Code ||
			got.Event.Activity != e.ActivityID || got.Event.Status != e.Status || got.Event.Actor.User.UID != e.ActorUID ||
			got.Event.User.UID != e.UserUID || got.Event.User.Name != e.User || got.Event.Process.CommandLine != e.CommandLine {
			t.Fatalf("row %d = %+v for %+v", i, got, row)
		}
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		t.Fatalf("event query after %d rows: want EOF, got %v", len(want), err)
	}
}

func TestSelectiveEventsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	want := []store.Row{eventTestRow(17, "/target"), eventTestRow(231, "/target")}
	t.Run("just acknowledged", func(t *testing.T) {
		_, h := eventServer(t, dir, 8192)
		var rows []store.Row
		for i := 257; i >= 0; i-- {
			path := "/items/" + fmt.Sprint(i)
			if i == 17 || i == 231 {
				path = "/target"
			}
			rows = append(rows, eventTestRow(i, path))
		}
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("replayed", func(t *testing.T) {
		_, h := eventServer(t, dir, 8192)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("retained selective search", func(t *testing.T) {
		s, h := eventServer(t, dir, 8192)
		if err := s.compact(t.Context(), compactionJob{cutoff: 258}); err != nil {
			t.Fatal(err)
		}
		if s.current.DictionaryRows != 258 {
			t.Fatalf("dictionary rows = %d, want 258", s.current.DictionaryRows)
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("work exhaustion", func(t *testing.T) {
		_, h := eventServer(t, dir, 1)
		w := eventRequest(t, h, http.MethodGet, eventURL)
		if w.Code != http.StatusServiceUnavailable || w.Body.String() != "query work budget exhausted\n" ||
			w.Header().Get("Bog-Next-Cursor") != "" || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
			t.Fatalf("events = %d %v %q", w.Code, w.Header(), w.Body)
		}
	})
}

func TestLimitedEventsSelectExactMatchesAcrossRuns(t *testing.T) {
	s, h := eventServer(t, t.TempDir(), 8<<20)
	at := eventEpoch.Add(time.Second)
	audit := func(ts time.Time, serial, actor int, status string) store.Row {
		return store.Row{TS: ts, Line: fmt.Sprintf(
			"type=USER_CMD msg=audit(1767312000.001:%d): uid=0 auid=%d msg='cmd=\"stat /srv/probe\" addr=192.0.2.5 res=%s'",
			serial, actor, status)}
	}
	appendRows := func(rows ...store.Row) {
		t.Helper()
		if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
			t.Fatalf("ingest = %d %q", w.Code, w.Body)
		}
	}
	archived := audit(at, 1, 42, "success")
	batch := []store.Row{archived}
	for i := range 32 {
		batch = append(batch, audit(at.Add(-time.Millisecond), i+10, 43, "success"))
	}
	appendRows(batch...)
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(batch))}))

	legacy := audit(at, 2, 42, "success")
	appendRows(legacy, audit(at.Add(-time.Millisecond), 3, 42, "failed"))
	requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(batch) + 2)}))

	earliest := audit(at.Add(-time.Millisecond), 4, 42, "success")
	latest := audit(at, 5, 42, "success")
	appendRows(latest, latest)
	appendRows(earliest)
	want := []store.Row{earliest, archived, legacy, latest, latest}
	const path = "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:02Z&class_uid=1007" +
		"&status_id=1&actor.user.uid=42&src_endpoint.ip=192.0.2.5&process.cmd_line=stat+%2Fsrv%2Fprobe"
	for _, limit := range []int{1, 2, 3, 5, 6} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			requireEvents(t, eventRequest(t, h, http.MethodGet, path+"&limit="+strconv.Itoa(limit)), want[:min(limit, len(want))]...)
		})
	}

	req := httpapi.EventRequest{Start: eventEpoch, End: at.Add(time.Second), Limit: 3,
		Filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity, Status: ingest.Success},
			ActorUID: "42", SourceIP: "192.0.2.5", CommandLine: "stat /srv/probe"}}
	bound := func() uint64 {
		t.Helper()
		var bytes uint64
		capture, err := s.OpenEventsWithScanReservation(t.Context(), req, nil, func(n uint64) error {
			bytes = n
			return nil
		})
		requireCheckpointOK(t, err)
		requireCheckpointOK(t, capture.Close())
		return bytes
	}
	before := bound()
	for range 24 {
		appendRows(latest)
	}
	if after := bound(); after != before {
		t.Fatalf("limited scan reservation changed from %d to %d after adding same-sized WAL rows", before, after)
	}
	requireEvents(t, eventRequest(t, h, http.MethodGet, path+"&limit=3"), want[:3]...)
}

func TestEventsRetainedCutoverAndRepair(t *testing.T) {
	dir := t.TempDir()
	early, late := eventTestRow(1, "/target"), eventTestRow(2, "/target")
	tie := late
	tie.Line = strings.Replace(tie.Line, " 200 102", " 201 102", 1)
	want := []store.Row{early, early, late, tie, late}
	bundle := filepath.Join(t.TempDir(), "bundle")
	t.Run("pinned view and successor", func(t *testing.T) {
		s, h := eventServer(t, dir, 1<<20)
		post := func(rows ...store.Row) {
			t.Helper()
			if w := eventRequest(t, h, http.MethodPost, "/ingest", rows...); w.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d %q", w.Code, w.Body)
			}
		}
		post(late, early, tie)
		req := httpapi.EventRequest{Start: eventEpoch, End: eventEpoch.Add(time.Minute),
			Filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.HTTPActivity, Path: "/target"}}, Limit: 10}
		req.ScanBytes = s.EventScanBytes(req)
		held, err := s.OpenEvents(t.Context(), req, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := held.Close(); err != nil {
				t.Error(err)
			}
		}()
		post(late, early)
		if err := s.compact(t.Context(), compactionJob{cutoff: 3}); err != nil {
			t.Fatal(err)
		}
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
		var rows []store.Row
		if err := held.Scan(t.Context(), req, nil, func(row httpapi.EventRow) error {
			rows = append(rows, row.Raw)
			return nil
		}); err != nil || !slices.Equal(rows, []store.Row{early, late, tie}) {
			t.Fatalf("held rows = %+v, %v", rows, err)
		}
		view, err := s.pinLocked(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(backup.ExportRecoveryView(t.Context(), testBackupView{&view.recoveryView}, bundle, wal.MaxTailBytes), view.close()); err != nil {
			t.Fatal(err)
		}
	})
	files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
	if err != nil || len(files) != 1 {
		t.Fatalf("segment indexes = %v, %v", files, err)
	}
	t.Run("absent", func(t *testing.T) {
		if err := os.Remove(files[0]); err != nil {
			t.Fatal(err)
		}
		_, h := eventServer(t, dir, 1<<20)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("corrupt", func(t *testing.T) {
		data, err := os.ReadFile(files[0])
		if err != nil || len(data) < 100 {
			t.Fatalf("rebuilt index = %d bytes, %v", len(data), err)
		}
		data[len(data)-1] ^= 1
		if err := os.WriteFile(files[0], data, 0600); err != nil {
			t.Fatal(err)
		}
		_, h := eventServer(t, dir, 1<<20)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
	t.Run("restore", func(t *testing.T) {
		restored := filepath.Join(t.TempDir(), "restored")
		if err := backup.Restore(t.Context(), bundle, restored); err != nil {
			t.Fatal(err)
		}
		_, h := eventServer(t, restored, 1<<20)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL), want...)
	})
}

func TestAuthenticationEventFiltersKeepRawIngest(t *testing.T) {
	_, h := eventServer(t, t.TempDir(), 8192)
	principal := func(i int, action, name string) store.Row {
		return store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Second),
			Line: fmt.Sprintf("Jan  2 00:00:%02d host sshd[42]: %s password for %s from 192.0.2.10 port 4242 ssh2", i, action, name)}
	}
	accepted, failed := principal(1, "Accepted", "ana"), principal(2, "Failed", "ana")
	raw := store.Row{TS: eventEpoch.Add(3 * time.Second), Line: "app queue=jobs depth=7"}
	if w := eventRequest(t, h, http.MethodPost, "/ingest", failed, raw, accepted, principal(2, "Failed", "bob")); w.Code != http.StatusNoContent {
		t.Fatalf("ingest = %d %q", w.Code, w.Body)
	}
	const prefix = "/events?class_uid=3002&user.name=ana&start=2026-01-02T00:00:01Z&end="
	for _, tt := range []struct {
		params string
		rows   []store.Row
		status []int
	}{
		{"2026-01-02T00:00:02Z", []store.Row{accepted}, []int{ingest.Success}},
		{"2026-01-02T00:00:03Z", []store.Row{accepted, failed}, []int{ingest.Success, ingest.Failure}},
		{"2026-01-02T00:00:03Z&status_id=2", []store.Row{failed}, []int{ingest.Failure}},
		{"2026-01-02T00:00:01Z", nil, nil},
	} {
		w := eventRequest(t, h, http.MethodGet, prefix+tt.params)
		if w.Code != http.StatusOK {
			t.Fatalf("event status = %d %q", w.Code, w.Body)
		}
		dec := json.NewDecoder(w.Body)
		for i, row := range tt.rows {
			var got struct {
				store.Row
				Event struct {
					Class  int `json:"class_uid"`
					Status int `json:"status_id"`
					User   struct{ Name string }
					Source struct{ IP string } `json:"src_endpoint"`
				}
			}
			if err := dec.Decode(&got); err != nil {
				t.Fatal(err)
			}
			if got.Row != row || got.Event.Status != tt.status[i] || got.Event.Class != ingest.Authentication ||
				got.Event.User.Name != "ana" || got.Event.Source.IP != "192.0.2.10" {
				t.Fatalf("unexpected event: %+v", got)
			}
		}
		if dec.More() {
			t.Fatal("extra authentication events")
		}
	}
	w := eventRequest(t, h, http.MethodGet, "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z&contains=queue")
	var got store.Row
	if w.Code != http.StatusOK {
		t.Fatalf("raw query = %d %q", w.Code, w.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got != raw {
		t.Fatalf("raw row = %+v, %v", got, err)
	}
}

func TestPackedProjectedEventsScanAndRebuild(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	var want []history.ProjectedEvent
	var lines = make(map[uint64]store.Row)
	filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{
		ClassUID: ingest.HTTPActivity, Path: "/projection", Code: 200,
	}}
	var saved map[string][]byte
	scan := func(s *retained, hideRaw bool) {
		t.Helper()
		view, err := s.pin(ctx)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, view.close()) }()
		if hideRaw {
			manifest := selectedCheckpointManifest(t, s)
			for _, segment := range manifest.Segments {
				from := filepath.Join(dir, segment.Name)
				to := from + ".hidden"
				requireCheckpointOK(t, os.Rename(from, to))
				defer func() { requireCheckpointOK(t, os.Rename(to, from)) }()
			}
		}
		if bound := view.reader.ProjectedScanBytes(); bound == 0 || bound > 2<<20 {
			t.Fatalf("projected scan bound = %d", bound)
		}
		start, end := eventEpoch.Add(4*time.Second), eventEpoch.Add(16*time.Second)
		call := func(work *store.QueryWork, visit func(history.ProjectedEvent) error) error {
			return view.reader.ScanProjectedEvents(ctx, start, end, filter, work, visit)
		}
		if err := call(store.NewQueryWork(ctx, 1), func(history.ProjectedEvent) error {
			t.Fatal("insufficient work visited a projection")
			return nil
		}); !errors.Is(err, store.ErrQueryWorkExhausted) {
			t.Fatalf("low work limit = %v", err)
		}
		var got []history.ProjectedEvent
		requireCheckpointOK(t, call(store.NewQueryWork(ctx, 8<<20), func(e history.ProjectedEvent) error {
			if !hideRaw {
				row, err := view.reader.ReadProjectedLine(ctx, e.Position, store.NewQueryWork(ctx, 8<<20))
				if err != nil {
					return err
				}
				if row != lines[e.Ordinal] {
					t.Fatalf("raw locator %d = %+v, want %+v", e.Ordinal, row, lines[e.Ordinal])
				}
			}
			e.Position = history.EventPosition{}
			got = append(got, e)
			return nil
		}))
		if !slices.Equal(want, got) {
			t.Fatalf("projected scan returned %d results, want %d ordered typed matches", len(got), len(want))
		}
	}
	func() {
		s, err := openRetained(dir)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
		for batch := range 2 {
			rows := make([]store.Row, 800)
			for i := range rows {
				path := "/projection"
				if i%3 != 0 {
					path = "/unselected"
				}
				row := eventTestRow(i, path)
				row.TS = eventEpoch.Add(time.Duration(i%30) * time.Second)
				rows[i] = row
				event, ok := ingest.ProjectEvent(row.Line)
				if !ok {
					t.Fatalf("invalid fixture line: %q", row.Line)
				}
				ordinal := uint64(batch*len(rows) + i)
				lines[ordinal] = row
				if i%30 >= 4 && i%30 < 16 && filter.Matches(event) {
					want = append(want, history.ProjectedEvent{Time: row.TS, Ordinal: ordinal, Event: event})
				}
			}
			requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
			requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64((batch + 1) * len(rows))}))
			requireCheckpointOK(t, s.reclaim(ctx))
		}
		slices.SortStableFunc(want, func(a, b history.ProjectedEvent) int { return a.Time.Compare(b.Time) })
		scan(s, false)
		scan(s, true)
		files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
		requireCheckpointOK(t, err)
		if len(files) != 2 {
			t.Fatalf("expected two indexes, found %v", files)
		}
		saved = make(map[string][]byte)
		for _, name := range files {
			data, err := os.ReadFile(name)
			requireCheckpointOK(t, err)
			if !bytes.HasPrefix(data, []byte("BOGPRJX1")) {
				t.Fatalf("expected compact index in %s", name)
			}
			saved[name] = data
		}
	}()
	for name, data := range saved {
		bad := bytes.Clone(data)
		bad[len(bad)/2] ^= 0xff
		requireCheckpointOK(t, os.WriteFile(name, bad, 0600))
	}
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
	for name, want := range saved {
		index, err := os.ReadFile(name)
		requireCheckpointOK(t, err)
		if !bytes.Equal(index, want) {
			t.Fatalf("rebuilt projection differs from %s", name)
		}
	}
	scan(s, true)
}

func TestPackedProjectionLargeMappedValueAndPin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	command := strings.Repeat("wide λ literal ", 3600)
	projector, err := ingest.CompileEventMappings(fmt.Appendf(nil,
		`{"mappings":[{"class_uid":1007,"pattern":"^action=[0-9]+$","fields":{"activity_id":1,"process.cmd_line":%q}}]}`, command))
	requireCheckpointOK(t, err)
	dir := t.TempDir()
	s, err := openRetainedWithProjector(ctx, dir, nil, projector)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.close(context.Background())) }()
	rows := make([]store.Row, 64)
	for i := range rows {
		rows[i] = store.Row{TS: eventEpoch, Line: fmt.Sprintf("action=%d", i)}
	}
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}))
	requireCheckpointOK(t, s.reclaim(ctx))
	files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
	requireCheckpointOK(t, err)
	if len(files) != 1 {
		t.Fatalf("event artifacts: %v", files)
	}
	stat, err := os.Stat(files[0])
	requireCheckpointOK(t, err)
	if stat.Size() > int64(len(command)+4096) {
		t.Fatalf("large value occupies %d bytes for %d-byte field", stat.Size(), len(command))
	}

	view, err := s.pin(ctx)
	requireCheckpointOK(t, err)
	reader := view.reader
	old := reader.Generation()
	entered, resume := make(chan struct{}), make(chan struct{})
	completed := make(chan error, 1)
	done := (<-chan error)(completed)
	go func() {
		i := 0
		err := reader.ScanProjectedEvents(ctx, eventEpoch, eventEpoch.Add(time.Second),
			ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity}, ActivityID: 1},
			store.NewQueryWork(ctx, 2<<20), func(row history.ProjectedEvent) error {
				if row.Event.CommandLine != command || row.Ordinal != uint64(i) {
					return fmt.Errorf("unexpected projection at ordinal %d", row.Ordinal)
				}
				if i == 0 {
					close(entered)
					select {
					case <-resume:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				i++
				return nil
			})
		if err == nil && i != len(rows) {
			err = fmt.Errorf("visited %d rows, want %d", i, len(rows))
		}
		completed <- err
	}()
	defer func() {
		cancel()
		// Leave the goroutine time to release its scan-owned references on
		// early failure as well as normal completion.
		if done != nil {
			requireCheckpointOK(t, <-done)
		}
		if view != nil {
			requireCheckpointOK(t, view.close())
		}
	}()
	select {
	case <-entered:
	case err := <-done:
		done = nil
		t.Fatalf("scan ended before first result: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireCheckpointOK(t, view.close())
	view = nil
	suffix := []store.Row{{TS: eventEpoch, Line: "action=99"}}
	requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, suffix), suffix))
	requireCheckpointOK(t, s.compact(ctx, compactionJob{cutoff: uint64(len(rows)) + 1}))
	requireCheckpointOK(t, s.reclaim(ctx))
	select {
	case <-old.Drained:
		t.Fatal("generation drained while the projection visitor was active")
	default:
	}
	close(resume)
	select {
	case err := <-done:
		done = nil
		requireCheckpointOK(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireCheckpointOK(t, s.reclaim(ctx))
	select {
	case <-old.Drained:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
