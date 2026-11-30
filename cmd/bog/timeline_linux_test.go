//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestRetainedIncidentTimeline(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	ts := func(second int) time.Time {
		return time.Date(2026, 1, 2, 0, 0, second, 0, time.UTC)
	}
	app := func(second int, line string) store.Row {
		return store.Row{TS: ts(second), Line: ts(second).Format(time.RFC3339) + " " + line}
	}
	ssh := func(second, pid int, host, user, ip string) store.Row {
		return store.Row{TS: ts(second), Line: fmt.Sprintf("Jan 2 00:00:%02d %s sshd[%d]: Accepted password for %s from %s port 4022 ssh2", second, host, pid, user, ip)}
	}
	clf := func(second int, ip, id string, status int) store.Row {
		return store.Row{TS: ts(second), Line: fmt.Sprintf(`%s - - [02/Jan/2026:00:00:%02d +0000] "GET /v1/orders?request_id=%s HTTP/1.1" %d 532`, ip, second, id, status)}
	}

	t.Run("ssh backfill and host pivot", func(t *testing.T) {
		before := app(2, "INFO cache warmed")
		warning := app(3, "WARN host=edge-01 user=ana retry <worker>")
		client, p := startTimelineTestServer(t, binary, before, warning)
		if home := client.expect(t, http.MethodGet, "/", "", http.StatusOK); !strings.Contains(string(home), `href="/timeline"`) {
			t.Fatal("Bog home lacks the Incident timeline link")
		}
		first := ssh(1, 41, "edge-01", "ana", "192.0.2.7")
		after := ssh(4, 42, "edge-010", "anabel", "192.0.2.8")
		last := ssh(5, 43, "edge-01", "lee", "192.0.2.9")
		ingestTimelineTestRows(t, client, first, after, last)

		bounds := timelineTestBounds(ts(1), ts(6))
		assertTimelineQuery(t, client, bounds, first, before, warning, after, last)
		rows := assertTimelineMatches(t, client, bounds, "user", "ana", first, warning)
		assertTimelineFields(t, rows[0], map[string]string{
			"class_uid": "3002", "user.name": "ana", "src_endpoint.ip": "192.0.2.7",
		})
		previous := timelineTestRawBlock{"Previous raw line (context)", before.Line}
		matched := timelineTestRawBlock{"Raw line", warning.Line}
		next := timelineTestRawBlock{"Next raw line (context)", after.Line}
		assertTimelineRawBlocks(t, rows[1], previous, matched, next)
		for _, tc := range []struct {
			name       string
			start, end int
			want       []timelineTestRawBlock
		}{
			{"previous only", 2, 4, []timelineTestRawBlock{previous, matched}},
			{"next only", 3, 5, []timelineTestRawBlock{matched, next}},
			{"no neighbors", 3, 4, []timelineTestRawBlock{matched}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bounds := timelineTestBounds(ts(tc.start), ts(tc.end))
				rows := assertTimelineMatches(t, client, bounds, "user", "ana", warning)
				assertTimelineRawBlocks(t, rows[0], tc.want...)
			})
		}
		pivot := timelineTestPath(bounds, "host", "edge-01")
		if !strings.Contains(html.UnescapeString(rows[0]), `href="`+pivot+`"`) {
			t.Fatalf("missing bounds-preserving host pivot %s in %s", pivot, rows[0])
		}
		assertTimelineMatches(t, client, bounds, "host", "edge-01", first, warning, last)
		stopTimelineTestServer(t, p)
	})

	t.Run("newest window and query methods", func(t *testing.T) {
		client, p := startTimelineTestServer(t, binary)
		rows := make([]store.Row, 101)
		for i := range rows {
			rows[i] = store.Row{TS: ts(i / 2), Line: fmt.Sprintf("INFO host=edge-01 seq=%03d", i)}
		}
		ingestTimelineTestRows(t, client, rows[:100]...)
		bounds := timelineTestBounds(ts(0), ts(120))
		path := timelineTestPath(bounds, "host", "edge-01")
		body := client.expect(t, http.MethodGet, path, "", http.StatusOK)
		if strings.Contains(string(body), "Older matches omitted") {
			t.Fatal("exactly 100 matches must fit without an omission notice")
		}
		ingestTimelineTestRows(t, client, rows[100])
		assertTimelineMatches(t, client, bounds, "host", "edge-01", rows[1:]...)
		body = client.expect(t, http.MethodGet, path, "", http.StatusOK)
		if !strings.Contains(string(body), "Older matches omitted") {
			t.Fatal("missing omission notice with 101 matches")
		}
		headers, _ := client.expectResponse(t, http.MethodPost, "/query", "", http.StatusMethodNotAllowed)
		if got := headers.Get("Allow"); got != "GET, DELETE" {
			t.Fatalf("POST /query Allow = %q", got)
		}
		for _, path := range []string{"/query", "/query?" + bounds.Encode()} {
			if got := client.expect(t, http.MethodDelete, path, "", http.StatusBadRequest); string(got) != "invalid cursor\n" {
				t.Fatalf("DELETE %s body = %q", path, got)
			}
		}
		stopTimelineTestServer(t, p)
	})

	t.Run("clf decoded once and append ties", func(t *testing.T) {
		file := app(4, "INFO service=orders request_id=r-7 retry=1")
		client, p := startTimelineTestServer(t, binary, file)
		upper := clf(6, "192.0.2.6", "r-7", 200)
		prefix := clf(3, "192.0.2.3", "r-70", 200)
		matching := clf(4, "192.0.2.4", "r-%37", 503)
		ingestTimelineTestRows(t, client, upper, prefix, matching)

		bounds := timelineTestBounds(ts(3), ts(6))
		assertTimelineQuery(t, client, bounds, prefix, file, matching)
		rows := assertTimelineMatches(t, client, bounds, "request", "r-7", file, matching)
		assertTimelineFields(t, rows[1], map[string]string{
			"class_uid": "4002", "http_request.url.path": "/v1/orders", "http_response.code": "503",
		})
		empty := client.expect(t, http.MethodGet, timelineTestPath(bounds, "request", "r-8"), "", http.StatusOK)
		if !strings.Contains(string(empty), "No matches") || strings.Contains(string(empty), "data-row-id=") {
			t.Errorf("missing empty results state: %s", empty)
		}
		stopTimelineTestServer(t, p)
	})
}

func startTimelineTestServer(t *testing.T, binary string, fileRows ...store.Row) (serviceClient, *child) {
	t.Helper()
	var flags []string
	if len(fileRows) > 0 {
		path := filepath.Join(t.TempDir(), "app.log")
		var contents strings.Builder
		for _, row := range fileRows {
			contents.WriteString(row.Line)
			contents.WriteByte('\n')
		}
		if err := os.WriteFile(path, []byte(contents.String()), 0600); err != nil {
			t.Fatal(err)
		}
		flags = []string{"-follow-file", path}
	}
	addr, client := startupTestAddress(t)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, privateDataDir(t), addr.String(), "", flags...)
	client.waitReady(t, p)
	client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
	if len(fileRows) > 0 {
		bounds := timelineTestBounds(fileRows[0].TS, fileRows[len(fileRows)-1].TS.Add(time.Second))
		path := "/query?" + bounds.Encode()
		deadline := time.Now().Add(8 * time.Second)
		for {
			if got := queryTimelineTestRows(t, client, path); slices.Equal(got, fileRows) {
				break
			} else if time.Now().After(deadline) {
				t.Fatalf("waiting for file rows: /query returned %+v, want %+v", got, fileRows)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return client, p
}

func stopTimelineTestServer(t *testing.T, p *child) {
	t.Helper()
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
	}
}

func ingestTimelineTestRows(t *testing.T, client serviceClient, rows ...store.Row) {
	t.Helper()
	var body strings.Builder
	enc := json.NewEncoder(&body)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	client.expect(t, http.MethodPost, "/ingest", body.String(), http.StatusNoContent)
}

func timelineTestBounds(start, end time.Time) url.Values {
	return url.Values{"start": {start.Format(time.RFC3339)}, "end": {end.Format(time.RFC3339)}}
}

func timelineTestPath(bounds url.Values, key, value string) string {
	q := url.Values{"start": {bounds.Get("start")}, "end": {bounds.Get("end")}, "key": {key}, "value": {value}}
	return "/timeline?" + q.Encode()
}

func queryTimelineTestRows(t *testing.T, client serviceClient, path string) []store.Row {
	t.Helper()
	_, body := client.expectResponse(t, http.MethodGet, path, "", http.StatusOK)
	if len(body) == 0 {
		return nil
	}
	rows, err := store.DecodeIngest(body)
	if err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return rows
}

func assertTimelineQuery(t *testing.T, client serviceClient, bounds url.Values, want ...store.Row) {
	t.Helper()
	if got := queryTimelineTestRows(t, client, "/query?"+bounds.Encode()); !slices.Equal(got, want) {
		t.Fatalf("committed /query rows = %+v, want %+v", got, want)
	}
}

func assertTimelineMatches(t *testing.T, client serviceClient, bounds url.Values, key, value string, want ...store.Row) []string {
	t.Helper()
	page := string(client.expect(t, http.MethodGet, timelineTestPath(bounds, key, value), "", http.StatusOK))
	articles := strings.Split(page, `<article data-row-id="`)[1:]
	if len(articles) != len(want) {
		t.Fatalf("%s=%s: got %d timeline matches, want %d: %s", key, value, len(articles), len(want), page)
	}
	for i, row := range want {
		articles[i], _, _ = strings.Cut(articles[i], "</article>")
		_, detail, _ := strings.Cut(articles[i], `<div class="timeline-detail">`)
		_, afterHeading, _ := strings.Cut(detail, "<h3>Raw line</h3>")
		raw := "<pre>" + html.EscapeString(row.Line) + "</pre>"
		timestamp := row.TS.Format(time.RFC3339)
		if !strings.HasPrefix(strings.TrimSpace(afterHeading), raw) || !strings.Contains(articles[i], timestamp) {
			t.Fatalf("timeline match %d lacks timestamp or exact raw text %q: %s", i, row.Line, articles[i])
		}
	}
	return articles
}

type timelineTestRawBlock struct {
	heading, line string
}

func assertTimelineRawBlocks(t *testing.T, article string, want ...timelineTestRawBlock) {
	t.Helper()
	_, detail, hasStart := strings.Cut(article, `<div class="timeline-detail">`)
	detail, _, hasEnd := strings.Cut(detail, "</details>")
	parts := strings.Split(detail, "<pre>")
	if !hasStart || !hasEnd || len(parts)-1 != len(want) {
		t.Fatalf("want %d raw blocks in the opened detail: %s", len(want), article)
	}
	for i, block := range want {
		heading := "<h3>" + block.heading + "</h3>"
		raw := html.EscapeString(block.line) + "</pre>"
		if !strings.HasSuffix(strings.TrimSpace(parts[i]), heading) || !strings.HasPrefix(parts[i+1], raw) {
			t.Fatalf("raw block %d: want %q above %q in %s", i+1, block.heading, block.line, detail)
		}
	}
}

func assertTimelineFields(t *testing.T, article string, want map[string]string) {
	t.Helper()
	for field, value := range want {
		_, after, found := strings.Cut(article, "<dt>"+field+"</dt>")
		if !found || !strings.HasPrefix(strings.TrimSpace(after), "<dd>"+html.EscapeString(value)+"</dd>") {
			t.Errorf("timeline lacks %s=%s: %s", field, value, article)
		}
	}
}
