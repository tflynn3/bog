//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"html/template"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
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
		previous := timelineTestRawBlock{"Context", before.Line}
		matched := timelineTestRawBlock{"Match", warning.Line}
		next := timelineTestRawBlock{"Context", after.Line}
		rawBlocks := []timelineTestRawBlock{previous, matched, next}
		assertTimelineRawBlocks(t, rows[0], timelineTestRawBlock{"Match", first.Line}, previous)
		assertTimelineRawBlocks(t, rows[1], rawBlocks...)
		t.Run("opened match in browser", func(t *testing.T) {
			assertTimelineBrowserContext(t, client, timelineTestPath(bounds, "user", "ana"), rawBlocks)
		})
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
		assertTimelineRawBlocks(t, rows[0], timelineTestRawBlock{"Context", prefix.Line}, timelineTestRawBlock{"Match", file.Line}, timelineTestRawBlock{"Context", matching.Line})
		assertTimelineRawBlocks(t, rows[1], timelineTestRawBlock{"Context", file.Line}, timelineTestRawBlock{"Match", matching.Line})
		assertTimelineFields(t, rows[1], map[string]string{
			"class_uid": "4002", "http_request.url.path": "/v1/orders", "http_response.code": "503",
		})
		empty := client.expect(t, http.MethodGet, timelineTestPath(bounds, "request", "r-8"), "", http.StatusOK)
		if !strings.Contains(string(empty), "No matches") || strings.Contains(string(empty), "data-row-id=") {
			t.Errorf("missing empty results state: %s", empty)
		}
		stopTimelineTestServer(t, p)
	})

	t.Run("one MiB ampersand-heavy match", func(t *testing.T) {
		client, p := startTimelineTestServer(t, binary)
		const prefix, suffix = "INFO user=ana payload=", `<worker> "&"'` + "\r\n"
		line := prefix + strings.Repeat("&", (1<<20)-len(prefix)-len(suffix)) + suffix
		ingestTimelineTestRows(t, client, store.Row{TS: ts(1), Line: line})

		path := timelineTestPath(timelineTestBounds(ts(1), ts(2)), "user", "ana")
		headers, body := client.expectResponse(t, http.MethodGet, path, "", http.StatusOK)
		if got := headers.Get("Content-Length"); got != strconv.Itoa(len(body)) {
			t.Fatalf("Content-Length = %q, received %d bytes", got, len(body))
		}
		page := string(body)
		_, match, found := strings.Cut(page, `<th scope="row">Match</th>`)
		match, _, closed := strings.Cut(match, "</tr>")
		_, raw, hasRaw := strings.Cut(match, "<pre>")
		raw, _, closedRaw := strings.Cut(raw, "</pre>")
		if !found || !closed || !hasRaw || !closedRaw || strings.Count(page, "<pre>") != 1 ||
			strings.Count(page, "data-row-id=") != 1 || !strings.Contains(match, `<time datetime="2026-01-02T00:00:01Z">`) {
			t.Fatal("expected one timestamped Match row with one raw line")
		}
		if strings.Contains(raw, "<") {
			t.Fatal("unescaped markup in the raw line")
		}
		if decoded := html.UnescapeString(raw); decoded != line {
			t.Fatalf("decoded %d bytes, want the exact %d-byte ingested line", len(decoded), len(line))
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
	enc.SetEscapeHTML(false)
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
		raw := timelineTestRawBlock{"Match", row.Line}.markupPrefix(row.TS.Format(time.RFC3339Nano))
		if strings.Count(articles[i], `<th scope="row">Match</th>`) != 1 || strings.Count(articles[i], raw) != 1 ||
			strings.Count(articles[i], "<time ") != 1 ||
			strings.Count(articles[i], "<pre>") != 1+strings.Count(articles[i], `<th scope="row">Context</th>`) {
			t.Fatalf("timeline result %d must have one timestamp and one exact match %q: %s", i, row.Line, articles[i])
		}
	}
	return articles
}

type timelineTestRawBlock struct {
	Label, Line string
}

func (b timelineTestRawBlock) markupPrefix(timestamp string) string {
	row := "<tr>"
	var clock string
	if b.Label == "Context" {
		row = `<tr class="timeline-context">`
	} else {
		clock = `<time datetime="` + timestamp + `">` + timestamp + "</time>"
	}
	return row + `<th scope="row">` + b.Label + "</th><td>" + clock + "<pre>" + html.EscapeString(b.Line) + "</pre>"
}

func assertTimelineRawBlocks(t *testing.T, article string, want ...timelineTestRawBlock) {
	t.Helper()
	_, table, hasStart := strings.Cut(article, `<table class="timeline-raw"`)
	table, _, hasEnd := strings.Cut(table, "</table>")
	rows := strings.Split(table, "<tr")[1:]
	if !hasStart || !hasEnd || len(rows) != len(want) {
		t.Fatalf("want %d raw rows in the result: %s", len(want), article)
	}
	// The stable article ID starts with the timestamp followed by its ordinal.
	timestamp, _, _ := strings.Cut(article, "/")
	for i, block := range want {
		row, _, _ := strings.Cut(rows[i], "</tr>")
		suffix, ok := strings.CutPrefix("<tr"+row, block.markupPrefix(timestamp))
		if !ok {
			t.Fatalf("raw row %d does not start with the expected label, timestamp, and raw text: %s", i+1, row)
		}
		if block.Label == "Match" {
			if !strings.HasPrefix(strings.TrimSpace(suffix), "<details>") {
				t.Fatalf("no details in Match row: %s", row)
			}
		} else if suffix != "</td>" {
			t.Fatalf("unexpected extra context content: %s", suffix)
		}
	}
}

func assertTimelineBrowserContext(t *testing.T, client serviceClient, path string, want []timelineTestRawBlock) {
	t.Helper()
	chromium := os.Getenv("BOG_TEST_CHROMIUM")
	if chromium == "" {
		var err error
		chromium, err = exec.LookPath("chromium")
		if err != nil {
			t.Skip("Chromium unavailable. Set BOG_TEST_CHROMIUM to its executable path.")
		}
	}
	target, err := url.Parse(client.base)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = client.http.Transport
	mux := http.NewServeMux()
	mux.Handle("/", proxy)
	// The same-origin driver opens the details in the browser. All fixture
	// data, timeline markup, and assets come from the shipped listener.
	mux.HandleFunc("/_timeline-test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := timelineBrowserDriver.Execute(w, struct {
			Path string
			Rows []timelineTestRawBlock
		}{path, want}); err != nil {
			t.Errorf("serve timeline browser driver: %v", err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, chromium, "--headless", "--no-sandbox", "--disable-dev-shm-usage",
		"--disable-background-networking", "--no-first-run", "--no-proxy-server",
		"--user-data-dir="+t.TempDir(), "--dump-dom", server.URL+"/_timeline-test")
	cmd.WaitDelay = 2 * time.Second
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("Chromium: %v (context: %v)\n%s", err, ctx.Err(), stderr.String())
	}
	if !strings.Contains(string(out), `<body data-timeline-test="passed">`) {
		t.Fatalf("opened timeline context browser regression:\n%s", out)
	}
}

var timelineBrowserDriver = template.Must(template.New("timeline-test").Parse(`
<!doctype html>
<meta charset="utf-8">
<body>
<output id="result"></output>
<script>
function check(frame) {
  try {
    const want = {{.Rows}};
    const assert = (ok, message) => { if (!ok) throw new Error(message); };
    const matches = frame.contentDocument.querySelectorAll('#timeline-results article[data-row-id]');
    assert(matches.length === 2, 'expected two timeline matches');
    matches[0].querySelector('tr:not(.timeline-context) summary').click();
    const match = matches[1];
    const rows = Array.from(match.querySelectorAll('table.timeline-raw tbody tr'));
    const rawLines = match.querySelectorAll('pre');
    assert(rows.length === want.length && rawLines.length === rows.length, 'wrong number of raw rows');
    assert(match.querySelectorAll('time').length === 1, 'expected one timestamp per article');
    assert(rows[1].querySelector('time')?.dateTime === '2026-01-02T00:00:03Z', 'timestamp must be in the Match row');
    const visibleRows = () => rows.filter(row => row.getClientRects().length > 0);
    const [closedRow, ...extraRows] = visibleRows();
    assert(closedRow === rows[1] && extraRows.length === 0, 'only Match should be visible when closed');
    const rawMatch = closedRow.querySelector('pre');
    assert(rawMatch.textContent === want[1].Line, 'wrong collapsed match text');
    closedRow.querySelector('summary').click();
    assert(match.querySelector('details').open, 'second match did not open');
    assert(visibleRows().length === rows.length, 'all raw rows should be visible when open');
    assert(rawMatch.getClientRects().length > 0, 'the original match must stay visible');
    const visible = match.innerText;
    let offset = 0;
    for (const [i, row] of Array.from(rows).entries()) {
      const {Label, Line} = want[i];
      assert(row.querySelector('th').innerText === Label, 'wrong label for raw row ' + i);
      assert(row.querySelector('pre').innerText === Line, 'wrong raw text for row ' + i);
      const index = visible.indexOf(Line);
      assert(index >= offset, 'raw row is out of visible order: ' + Line);
      offset = index + Line.length;
    }
    document.body.dataset.timelineTest = 'passed';
  } catch (error) {
    document.getElementById('result').textContent = error.message;
  }
}
</script>
<iframe src="{{.Path}}" title="Incident timeline under test" onload="check(this)"></iframe>
</body>`))

func assertTimelineFields(t *testing.T, article string, want map[string]string) {
	t.Helper()
	for field, value := range want {
		_, after, found := strings.Cut(article, "<dt>"+field+"</dt>")
		if !found || !strings.HasPrefix(strings.TrimSpace(after), "<dd>"+html.EscapeString(value)+"</dd>") {
			t.Errorf("timeline lacks %s=%s: %s", field, value, article)
		}
	}
}
