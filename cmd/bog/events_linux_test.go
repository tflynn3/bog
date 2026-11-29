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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/backup"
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
			base, err := os.MkdirTemp(mount, "event-index-restart-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.RemoveAll(base); err != nil {
					t.Error(err)
				}
			})
			dir := filepath.Join(base, "data")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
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
			filler := filepath.Join(base, "fill")
			if !t.Run("unrelated startup ENOSPC", func(t *testing.T) {
				fillEventTestDisk(t, filler, 0)
				s, err := openRetained(dir)
				if err == nil {
					t.Fatal(errors.Join(errors.New("startup succeeded without space to register a history pin"), s.close(t.Context())))
				}
				if !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), ".bog-history-pin-") {
					t.Fatalf("startup failure = %v, want history pin ENOSPC", err)
				}
				if err := os.Remove(filler); err != nil {
					t.Fatal(err)
				}
			}) || !t.Run("crash", func(t *testing.T) {
				// Crash recovery can reclaim the abandoned generation pin's
				// block and use it to register the new pin.
				probe, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				addr := probe.Addr().String()
				if err := probe.Close(); err != nil {
					t.Fatal(err)
				}
				p := startChild(t, binary, dir, addr, "")
				newServiceClient(addr).waitReady(t, p)
				err = p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
				var exit *exec.ExitError
				if !errors.As(err, &exit) {
					t.Fatalf("SIGKILL = %v: %s", err, p.logs.String())
				}
				if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
					t.Fatalf("SIGKILL = %v: %s", err, p.logs.String())
				}
			}) {
				return
			}
			if !t.Run("full disk", func(t *testing.T) {
				fillEventTestDisk(t, filler, 0)
				s, h := eventServerWithControl(t, dir, 1<<20, true)
				s.startMaintenance(true)
				t.Cleanup(s.stopMaintenance)
				request(t, h, http.MethodGet, "/healthz", http.StatusOK)
				for _, url := range urls {
					if got := request(t, h, http.MethodGet, url, http.StatusServiceUnavailable); got != "event index unavailable\n" {
						t.Fatalf("%s body = %q", url, got)
					}
				}
				checkRaw(t, h, seed)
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
				checkRaw(t, h, seed)
				if err := os.Remove(filler); err != nil {
					t.Fatal(err)
				}
				deadline := time.NewTimer(5 * time.Second)
				defer deadline.Stop()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for s.EventAvailability() != nil {
					select {
					case err := <-s.fatal:
						t.Fatal(err)
					case <-deadline.C:
						t.Fatal("event index did not recover with manual compaction enabled")
					case <-tick.C:
					}
				}
				for i, url := range urls {
					if got := request(t, h, http.MethodGet, url, http.StatusOK); got != savedEvents[i] {
						t.Fatalf("%s after live recovery = %q, want %q", url, got, savedEvents[i])
					}
				}
				request(t, h, http.MethodPost, "/ingest", http.StatusNoContent, reposted)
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
}

func fillEventTestDisk(t *testing.T, filler string, leaveBlocks uint64) {
	t.Helper()
	var fs syscall.Statfs_t
	if err := syscall.Statfs(filepath.Dir(filler), &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Bavail <= leaveBlocks {
		t.Fatalf("cannot fill tmpfs with %d available blocks and leave %d", fs.Bavail, leaveBlocks)
	}
	f, err := os.OpenFile(filler, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	allocErr := syscall.Fallocate(int(f.Fd()), 0, 0, int64(fs.Bavail-leaveBlocks)*int64(fs.Frsize))
	if err := errors.Join(allocErr, f.Close()); err != nil {
		t.Fatalf("fill tmpfs: %v", err)
	}
	if err := syscall.Statfs(filepath.Dir(filler), &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Bavail != leaveBlocks {
		t.Fatalf("available tmpfs blocks = %d, want %d", fs.Bavail, leaveBlocks)
	}
}

func testLiveEventIndexRecovery(t *testing.T, binary, mount string) {
	t.Helper()
	base, err := os.MkdirTemp(mount, "event-index-live-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Error(err)
		}
	})
	dir, filler := filepath.Join(base, "data"), filepath.Join(base, "fill")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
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

	const seedCount = 960
	const query = "?start=2026-01-02T00:00:00Z&end=2026-01-02T01:00:00Z&limit=1000"
	classes := []int{4002, 3002}
	indexed := make([][]store.Row, len(classes))
	rows := make([]store.Row, seedCount+1)
	var seed, next bytes.Buffer
	enc := json.NewEncoder(&seed)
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
		if i == seedCount {
			enc = json.NewEncoder(&next)
		} else if kind := i % 3; kind < len(classes) {
			indexed[kind] = append(indexed[kind], rows[i])
		}
		if err := enc.Encode(rows[i]); err != nil {
			t.Fatal(err)
		}
	}
	if seed.Len() != 110080 || next.Len() != 126 {
		t.Fatalf("fixture sizes = %d and %d bytes", seed.Len(), next.Len())
	}
	initial := start()
	client.expect(t, http.MethodPost, "/ingest", seed.String(), http.StatusNoContent)
	stop(initial)

	fillEventTestDisk(t, filler, 1)
	p := start()
	eventPath := func(class int) string { return "/events" + query + "&class_uid=" + fmt.Sprint(class) }
	for _, class := range classes {
		if got := client.expect(t, http.MethodGet, eventPath(class), "", http.StatusServiceUnavailable); string(got) != "event index unavailable\n" {
			t.Fatalf("class %d while full: %q", class, got)
		}
	}
	if got := client.expect(t, http.MethodPost, "/ingest", next.String(), http.StatusServiceUnavailable); string(got) != "disk full\n" {
		t.Fatalf("ingest while full: %q", got)
	}
	body := client.expect(t, http.MethodGet, "/query"+query, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), rows[:seedCount])

	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	recovered, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for i, class := range classes {
		req, err := http.NewRequestWithContext(recovered, http.MethodGet, client.base+eventPath(class), nil)
		if err != nil {
			t.Fatal(err)
		}
		for {
			resp, err := client.http.Do(req)
			if err != nil {
				t.Fatalf("poll event recovery for class %d: %v", class, err)
			}
			body := serviceResponse(t, resp)
			if resp.StatusCode == http.StatusOK {
				requireEventRows(t, bytes.NewReader(body), indexed[i]...)
				break
			}
			if resp.StatusCode != http.StatusServiceUnavailable || string(body) != "event index unavailable\n" {
				t.Fatalf("class %d during recovery = %d %q", class, resp.StatusCode, body)
			}
			select {
			case <-recovered.Done():
				t.Fatalf("class %d did not recover within 15s: %v", class, recovered.Err())
			case <-tick.C:
			}
		}
	}

	client.expect(t, http.MethodPost, "/ingest", next.String(), http.StatusNoContent)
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
	body = client.expect(t, http.MethodGet, "/query"+query, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), rows)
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
				Source   struct {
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
		e, ok := ingest.MapEvent(row.Line)
		if !ok || !got.TS.Equal(row.TS) || got.Line != row.Line || got.Event.ClassUID != e.ClassUID ||
			got.Event.Source.IP != e.SourceIP || got.Event.Request.Method != e.Method ||
			got.Event.Request.URL.Path != e.Path || got.Event.Response.Code != e.Code {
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
			Filter: ingest.EventFilter{ClassUID: ingest.HTTPActivity, Path: "/target"}, Limit: 10}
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
