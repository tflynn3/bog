package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// Exercise the browser's HTTP contract against the shipped command. The
// managed Chromium journey also checks DOM rendering and form behavior.
func testBrowserHistorySearch(t *testing.T, binary, addr string) {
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
