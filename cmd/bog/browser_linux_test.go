package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
)

// Exercise the browser's HTTP contract against the shipped command. The
// managed Chromium journey also checks DOM rendering and form behavior.
func testBrowserHistorySearch(t *testing.T, binary, addr string) {
	t.Run("database_status_enospc", func(t *testing.T) { testDatabaseStatusWithKernelENOSPC(t, binary, addr) })
	const capBytes = 140
	const seed = `{"ts":"2026-01-02T00:00:02Z","line":"ERR <b>edge</b> \"é\""}
{"ts":"2026-01-02T00:00:00Z","line":"ERR start"}
{"ts":"2026-01-02T00:00:02Z","line":"ERR app req=7"}
{"ts":"2026-01-02T00:00:03Z","line":"err lower"}
{"ts":"2026-01-02T00:00:04Z","line":"INFO /health"}
{"ts":"2026-01-02T00:00:05Z","line":"ERR end"}
{"ts":"2026-01-02T00:00:01Z","line":"WARN boot"}
`
	const backfill = `{"ts":"2026-01-02T00:00:02Z","line":"ERR app req=8"}` + "\n"
	dir := privateDataDir(t)
	client := newServiceClient(addr)
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, dir, addr, "", "-query-max-response-bytes", strconv.Itoa(capBytes))
		client.waitReady(t, p)
		return p
	}
	p := start()
	headers, empty := client.expectResponse(t, http.MethodGet, "/", "", http.StatusOK)
	if headers.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET / cache headers = %v", headers)
	}
	for id, want := range map[string]string{
		"database-health": "Online", "write-status": "Ready", "checkpoint-compression-ratio": "No checkpoint yet",
		"resident-memory-budget-bytes": "268435456", "data-directory-allocated-bytes": strconv.FormatUint(duAllocatedBytes(t, dir), 10),
	} {
		if got := browserStatusField(t, empty, id); got != want {
			t.Errorf("empty page %s = %q, want %q", id, got, want)
		}
	}
	client.expect(t, http.MethodPost, "/ingest", seed, http.StatusNoContent)
	p.stop(t)
	p = start()
	defer p.stop(t)

	headers, html := client.expectResponse(t, http.MethodGet, "/", "", http.StatusOK)
	if !strings.HasPrefix(headers.Get("Content-Type"), "text/html") ||
		!bytes.Contains(html, []byte(`id="search-form"`)) ||
		!bytes.Contains(html, []byte(`src="/ui/search.js"`)) {
		t.Fatal("GET / did not serve the history search form and script")
	}
	for _, marker := range []string{
		`id="event-search-form"`, `name="class_uid"`, `name="user.name"`, `name="status_id"`,
		`name="http_request.url.path"`, `name="http_response.code"`, `src="/ui/events.js"`, `src="/ui/live.js"`,
		`id="database-status"`, `Database status`, `Checkpoint compression ratio`,
	} {
		if !bytes.Contains(html, []byte(marker)) {
			t.Errorf("GET / missing %s", marker)
		}
	}
	headers, script := client.expectResponse(t, http.MethodGet, "/ui/events.js", "", http.StatusOK)
	if !strings.HasPrefix(headers.Get("Content-Type"), "text/javascript") ||
		headers.Get("X-Content-Type-Options") != "nosniff" || !bytes.Contains(script, []byte("fetch('/events?")) {
		t.Fatal("GET /ui/events.js did not serve the embedded event search script")
	}
	status := readDatabaseStatus(t, client)
	if status.WriteStatus != httpapi.WriteReady || status.EventSearchStatus != httpapi.EventSearchReady ||
		status.FilesystemAvailableBytes == nil || *status.FilesystemAvailableBytes == 0 ||
		browserStatusField(t, html, "write-status") != "Ready" || browserStatusField(t, html, "event-search-status") != "Ready" {
		t.Fatalf("status after restart = %+v", status)
	}
	if status.DataDirectoryAllocatedBytes == nil || *status.DataDirectoryAllocatedBytes != duAllocatedBytes(t, dir) ||
		browserStatusField(t, html, "data-directory-allocated-bytes") != strconv.FormatUint(*status.DataDirectoryAllocatedBytes, 10) {
		t.Fatalf("allocated bytes do not match du: %+v", status)
	}
	proc, err := os.Open(filepath.Join("/proc", strconv.Itoa(p.cmd.Process.Pid), "status"))
	if err != nil {
		t.Fatal(err)
	}
	rss, err := readVmRSS(proc)
	if err := errors.Join(err, proc.Close()); err != nil {
		t.Fatal(err)
	}
	const tolerance = 8 << 20
	pageRSS := browserStatusBytes(t, html, "resident-memory-bytes")
	if status.ResidentMemoryBytes == nil || *status.ResidentMemoryBytes == 0 || *status.ResidentMemoryBytes > status.ResidentMemoryBudgetBytes ||
		pageRSS == 0 || pageRSS > status.ResidentMemoryBudgetBytes || pageRSS+tolerance < rss || rss+tolerance < pageRSS {
		t.Fatalf("page RSS = %d, JSON RSS = %v, process VmRSS = %d", pageRSS, status.ResidentMemoryBytes, rss)
	}
	for _, method := range []string{http.MethodPost, http.MethodHead} {
		headers, _ := client.expectResponse(t, method, "/statusz", "", http.StatusMethodNotAllowed)
		if headers.Get("Allow") != "GET" || headers.Get("Cache-Control") != "no-store" {
			t.Errorf("%s /statusz headers = %v", method, headers)
		}
	}
	client.expect(t, http.MethodGet, "/statusz/", "", http.StatusNotFound)
	client.expect(t, http.MethodGet, "/statusz/extra", "", http.StatusNotFound)

	type row struct {
		TS   string `json:"ts"`
		Line string `json:"line"`
	}
	earliest := row{"2026-01-02T00:00:00Z", "ERR start"}
	edge := row{"2026-01-02T00:00:02Z", `ERR <b>edge</b> "é"`}
	old := row{"2026-01-02T00:00:02Z", "ERR app req=7"}
	added := row{"2026-01-02T00:00:02Z", "ERR app req=8"}
	page := func(contains, cursor string, hasNext bool, want ...row) string {
		t.Helper()
		q := url.Values{"start": {earliest.TS}, "end": {"2026-01-02T00:00:05Z"}, "contains": {contains}}
		if cursor == "" {
			q.Set("page", "1")
		} else {
			q.Set("cursor", cursor)
		}
		headers, body := client.expectResponse(t, http.MethodGet, "/query?"+q.Encode(), "", http.StatusOK)
		if len(body) > capBytes {
			t.Fatalf("query body contains %d bytes, want at most %d", len(body), capBytes)
		}
		for i, expected := range want {
			line, remaining, ok := bytes.Cut(body, []byte("\n"))
			if !ok {
				t.Fatalf("row %d missing its NDJSON newline: %q", i, body)
			}
			var got row
			if err := json.Unmarshal(line, &got); err != nil || got != expected {
				t.Fatalf("row %d = %+v (%v), want %+v", i, got, err, expected)
			}
			body = remaining
		}
		if len(body) != 0 {
			t.Fatalf("unexpected trailing data: %q", body)
		}
		next := headers.Get("Bog-Next-Cursor")
		if (next != "") != hasNext {
			t.Fatalf("continuation present = %t, want %t", next != "", hasNext)
		}
		return next
	}

	held := page("ERR", "", true, earliest, edge)
	client.expect(t, http.MethodPost, "/ingest", backfill, http.StatusNoContent)
	page("ERR", held, false, old)

	fresh := page("ERR", "", true, earliest, edge)
	page("ERR", fresh, false, old, added)
	page(`<b>edge</b> "é"`, "", false, edge)
	page("req=.", "", false)
	page("absent", "", false)
}

func browserStatusField(t *testing.T, page []byte, id string) string {
	t.Helper()
	_, opening, ok := bytes.Cut(page, []byte(`<dd id="`+id+`"`))
	if !ok {
		t.Fatalf("page is missing status field %s", id)
	}
	_, contents, ok := bytes.Cut(opening, []byte(">"))
	if !ok {
		t.Fatalf("page has incomplete opening tag for %s", id)
	}
	value, _, ok := bytes.Cut(contents, []byte("</dd>"))
	if !ok {
		t.Fatalf("page has no closing tag for %s", id)
	}
	return string(value)
}

func browserStatusBytes(t *testing.T, page []byte, id string) uint64 {
	t.Helper()
	value := browserStatusField(t, page, id)
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		t.Fatalf("page %s = %q, want a byte count: %v", id, value, err)
	}
	return n
}

func readDatabaseStatus(t *testing.T, client serviceClient) httpapi.DatabaseStatus {
	t.Helper()
	headers, body := client.expectResponse(t, http.MethodGet, "/statusz", "", http.StatusOK)
	var status httpapi.DatabaseStatus
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatalf("decode /statusz: %v: %s", err, body)
	}
	if headers.Get("Cache-Control") != "no-store" || headers.Get("Content-Type") != "application/json" ||
		status.Health != "online" || status.ResidentMemoryBudgetBytes != 268435456 {
		t.Fatalf("GET /statusz = %s, headers = %v", body, headers)
	}
	return status
}

func testDatabaseStatusWithKernelENOSPC(t *testing.T, binary, addr string) {
	mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
	if mount == "" {
		t.Skip("requires a dedicated writable tmpfs")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	const tmpfsMagic = 0x01021994
	if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (256<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
		t.Fatalf("expected an empty tmpfs of at most 256 MiB, got %+v", fs)
	}
	base, err := os.MkdirTemp(mount, "status-")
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
	p := startChild(t, binary, dir, addr, "")
	client := newServiceClient(addr)
	client.waitReady(t, p)
	const (
		seed    = `{"ts":"2026-01-02T00:00:01Z","line":"seed"}` + "\n"
		refused = `{"ts":"2026-01-02T00:00:02Z","line":"refused"}` + "\n"
		resumed = `{"ts":"2026-01-02T00:00:03Z","line":"resumed"}` + "\n"
		query   = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z"
	)
	check := func(want httpapi.WriteStatus, label string, positive bool) {
		t.Helper()
		_, page := client.expectResponse(t, http.MethodGet, "/", "", http.StatusOK)
		if got := browserStatusField(t, page, "write-status"); got != label ||
			browserStatusField(t, page, "database-health") != "Online" ||
			(browserStatusBytes(t, page, "filesystem-available-bytes") > 0) != positive {
			t.Fatalf("page write status = %q, want %q, Online health, and positive availability = %t", got, label, positive)
		}
		got := readDatabaseStatus(t, client)
		if got.WriteStatus != want || got.EventSearchStatus != httpapi.EventSearchReady ||
			got.FilesystemAvailableBytes == nil || (*got.FilesystemAvailableBytes > 0) != positive {
			t.Fatalf("status = %+v, want %s and positive availability = %t", got, want, positive)
		}
	}
	const warning = "Disk full. Free space to resume writes."
	client.expect(t, http.MethodPost, "/ingest", seed, http.StatusNoContent)
	check(httpapi.WriteReady, "Ready", true)
	if err := syscall.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	filler := filepath.Join(base, "fill")
	f, err := os.OpenFile(filler, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(syscall.Fallocate(int(f.Fd()), 0, 0, int64(fs.Bavail)*int64(fs.Frsize)), f.Close()); err != nil {
		t.Fatalf("fill tmpfs: %v", err)
	}
	check(httpapi.WriteDiskFull, warning, false)
	if body := client.expect(t, http.MethodPost, "/ingest", refused, http.StatusServiceUnavailable); string(body) != "disk full\n" {
		t.Fatalf("ENOSPC response = %q", body)
	}
	client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
	if body := client.expect(t, http.MethodGet, query, "", http.StatusOK); string(body) != seed {
		t.Fatalf("query during ENOSPC = %s", body)
	}
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	check(httpapi.WriteDiskFull, warning, true)
	client.expect(t, http.MethodPost, "/ingest", resumed, http.StatusNoContent)
	check(httpapi.WriteReady, "Ready", true)
	if body := client.expect(t, http.MethodGet, query, "", http.StatusOK); string(body) != seed+resumed {
		t.Fatalf("query after recovery = %s", body)
	}
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
	}
}
