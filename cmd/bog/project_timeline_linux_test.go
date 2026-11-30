//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

const sharedTimelineFixture = `{"projects":["a","b","c"],"accounts":{
	"writer":{"password":"writer","grants":{"a":["send"],"b":["send"],"c":["send"]}},
	"reader":{"password":"reader","grants":{"a":["search"],"b":["search"]}},
	"svc":{"password":"svc","grants":{"c":["send"]}}
}}`

const sharedTimelineURL = "/projects/timeline"
const sharedTimelineStart = "2026-01-02T00:00:00Z"

var sharedTimelineArticles = regexp.MustCompile(`(?s)<article data-row-id="([^"]+)" class="timeline-match" data-project="([^"]+)">(.*?)</article>`)

func startSharedTimelineTestServer(t *testing.T) serviceClient {
	t.Helper()
	client, p := startSharedTimelineFixtureServer(t, sharedTimelineFixture)
	t.Cleanup(func() { stopTimelineTestServer(t, p) })
	return client
}

func startSharedTimelineFixtureServer(t *testing.T, fixture string) (serviceClient, *child) {
	t.Helper()
	binary := buildVolumeTestBinary(t)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	config := writeProjectFixture(t, fixture, 0600)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, privateDataDir(t), addr.String(), "",
		"-project-config", config, "-query-concurrency=1")
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, startup, client, p, addr.Port)
	return client, p
}

func sharedTimelineRequest(t *testing.T, client serviceClient, method, path, account, data string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if account != "" {
		req.SetBasicAuth(account, account)
	}
	resp, err := client.http.Do(req)
	if err != nil {
		t.Fatalf("%s %s as %s: %v", method, path, account, err)
	}
	return resp
}

func sharedTimelineResponse(t *testing.T, client serviceClient, method, path, account, data string, status int) string {
	t.Helper()
	resp := sharedTimelineRequest(t, client, method, path, account, data)
	body := string(serviceResponse(t, resp))
	if resp.StatusCode != status {
		t.Fatalf("%s %s as %s = %d, want %d: %.2000s", method, path, account, resp.StatusCode, status, body)
	}
	return body
}

func ingestSharedTimelineRows(t *testing.T, client serviceClient, id string, rows ...store.Row) {
	t.Helper()
	sharedTimelineResponse(t, client, http.MethodPost, "/projects/"+id+"/ingest", "writer",
		string(encodeCheckpointBatch(t, rows)), http.StatusNoContent)
}

func TestSharedProjectTimelineListener(t *testing.T) {
	client := startSharedTimelineTestServer(t)
	// Append b before a. Equal timestamps still sort by the project ID,
	// then by the append ordinal within each project.
	for _, id := range []string{"b", "a", "c"} {
		rows := make([]store.Row, 60)
		for i := range rows {
			rows[i] = projectDownloadRow(i/2, fmt.Sprintf("user=ana %s-entry-%02d", id, i))
		}
		ingestSharedTimelineRows(t, client, id, rows...)
	}
	home := sharedTimelineResponse(t, client, http.MethodGet, "/", "reader", "", 200)
	if !strings.Contains(home, `href="/projects/timeline">Incident timeline</a>`) {
		t.Fatal("shared home page has no Incident timeline link")
	}
	path := sharedTimelineURL + "?start=" + sharedTimelineStart + "&end=2026-01-02T00:01:00Z&key=user&value=ana"
	sharedTimelineResponse(t, client, http.MethodGet, path, "", "", 401)
	sharedTimelineResponse(t, client, http.MethodGet, path, "svc", "", 403)
	sharedTimelineResponse(t, client, http.MethodPatch, "/projects/a/query", "reader", "", 405)
	body := sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", 200)
	if !strings.Contains(body, "Older matches omitted") || strings.Contains(body, "c-entry-") ||
		strings.Contains(body, `data-project="c"`) {
		t.Fatal("expected omission notice and no rows from project c")
	}
	rows := sharedTimelineArticles.FindAllStringSubmatch(body, -1)
	if len(rows) != 100 {
		t.Fatalf("visible matches = %d, want 100", len(rows))
	}
	checkRow := func(row []string, id string, ordinal int, ts time.Time) {
		t.Helper()
		wantID := fmt.Sprintf("%s/%s/%d", id, ts.Format(time.RFC3339Nano), ordinal)
		wantRaw := fmt.Sprintf("<pre>user=ana %s-entry-%02d</pre>", id, ordinal)
		if row[1] != wantID || row[2] != id || strings.Count(row[3], "<pre>") != 1 || !strings.Contains(row[3], wantRaw) ||
			!strings.Contains(row[3], "<strong>"+id+"</strong>") {
			t.Fatalf("want %s and %s, got %q", wantID, wantRaw, row)
		}
	}
	for i, row := range rows {
		ordinal := 10 + 2*(i/4) + i%2
		id := []string{"a", "b"}[(i%4)/2]
		checkRow(row, id, ordinal, projectDownloadRow(ordinal/2, "").TS)
	}

	// Watch sends the same GET. An acknowledged later append enters the
	// window and the surviving entries keep their IDs.
	ingestSharedTimelineRows(t, client, "b", projectDownloadRow(40, "user=ana b-entry-60"))
	refresh := sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", 200)
	refreshed := sharedTimelineArticles.FindAllStringSubmatch(refresh, -1)
	if len(refreshed) != 100 {
		t.Fatalf("refreshed matches = %d, want 100", len(refreshed))
	}
	for i, row := range refreshed[:99] {
		if row[1] != rows[i+1][1] {
			t.Fatalf("row %d changed ID on refresh: %s, want %s", i, row[1], rows[i+1][1])
		}
	}
	checkRow(refreshed[99], "b", 60, projectDownloadRow(40, "").TS)
}

func TestSharedProjectTimelineContextListener(t *testing.T) {
	client := startSharedTimelineTestServer(t)
	const access = `192.0.2.8 - - [02/Jan/2026:00:00:03 +0000] "GET /jobs?request_id=r-7 HTTP/1.1" 503 91`
	const app = "app request_id=r-7 job=sync"
	const retry = "edge request_id=r-7 retry=2"
	ingestSharedTimelineRows(t, client, "a",
		projectDownloadRow(1, "db queue warm"), projectDownloadRow(4, app), projectDownloadRow(7, "db sync done"))
	ingestSharedTimelineRows(t, client, "b",
		projectDownloadRow(2, "edge upstream ready"), projectDownloadRow(3, access), projectDownloadRow(6, "edge upstream retry"))
	ingestSharedTimelineRows(t, client, "c", projectDownloadRow(5, "secret request_id=r-7"))

	type result struct {
		project, line, previous, next string
		second                        int
	}
	want := []result{
		{"b", access, "edge upstream ready", "edge upstream retry", 3},
		{"a", app, "db queue warm", "db sync done", 4},
	}
	check := func(path string, want []result) {
		t.Helper()
		body := sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", 200)
		if strings.Contains(body, `data-project="c"`) || strings.Contains(body, "secret request_id") {
			t.Fatal("unauthorized project c in timeline")
		}
		if !strings.Contains(body, `id="timeline-watch-toggle"`) {
			t.Fatal("shared timeline has no Watch control")
		}
		rows := sharedTimelineArticles.FindAllStringSubmatch(body, -1)
		if len(rows) != len(want) {
			t.Fatalf("got %d matches, want %d", len(rows), len(want))
		}
		for i, expected := range want {
			article := rows[i][3]
			ts := projectDownloadRow(expected.second, "").TS.Format(time.RFC3339)
			match := `<th scope="row">Match</th><td><time datetime="` + ts + `">` + ts + `</time><pre>` + html.EscapeString(expected.line) + `</pre>`
			if rows[i][2] != expected.project || !strings.Contains(article, "<strong>"+expected.project+"</strong>") ||
				strings.Count(article, "<pre>") != 1 || !strings.Contains(article, match) {
				t.Fatalf("result %d: want %s with exact Match %q, got %s", i, expected.project, expected.line, article)
			}
			_, details, open := strings.Cut(article, "<details>")
			details, _, close := strings.Cut(details, "</details>")
			if !open || !close || strings.Count(details, `class="timeline-context-line"`) != strings.Count(article, `class="timeline-context-line"`) {
				t.Fatalf("result %d: missing Details or context outside Details: %s", i, article)
			}
			for _, neighbor := range []struct{ label, line string }{{"Previous", expected.previous}, {"Next", expected.next}} {
				label := `<th scope="row">` + neighbor.label + `</th>`
				if neighbor.line == "" {
					if strings.Contains(article, label) {
						t.Fatalf("result %d: unexpected %s neighbor: %s", i, neighbor.label, article)
					}
					continue
				}
				line := html.EscapeString(neighbor.line)
				if strings.Count(article, line) != 1 || !strings.Contains(details, label+`<td><div class="timeline-context-line">`+line+`</div></td>`) {
					t.Fatalf("result %d: want one %s neighbor %q in Details: %s", i, neighbor.label, neighbor.line, article)
				}
			}
			if expected.line == access && (!strings.Contains(article, "<dt>class_uid</dt> <dd>4002</dd>") ||
				!strings.Contains(article, "<dt>http_response.code</dt> <dd>503</dd>")) {
				t.Fatalf("Common Log Format projection missing: %s", article)
			}
		}
	}
	path := sharedTimelineURL + "?start=" + sharedTimelineStart + "&key=request&value=r-7"
	check(path, want)
	ingestSharedTimelineRows(t, client, "b", projectDownloadRow(8, retry))
	check(path, append(want, result{"b", retry, "edge upstream retry", "", 8}))
	// The lower bound includes b03 but excludes its preceding line. The upper
	// bound excludes b06 and all later lines from both matches and context.
	check(sharedTimelineURL+"?start=2026-01-02T00:00:03Z&end=2026-01-02T00:00:06Z&key=request&value=r-7",
		[]result{{"b", access, "", "", 3}, {"a", app, "", "", 4}})
}

func TestSharedProjectTimelineContendsWithProjectQuery(t *testing.T) {
	client := startSharedTimelineTestServer(t)
	ingestSharedTimelineRows(t, client, "a", projectDownloadRow(1, "user=ana a-entry"))
	const lineBytes = 640 << 10
	raw := strings.Repeat("x", lineBytes)
	for range 12 {
		ingestSharedTimelineRows(t, client, "b", projectDownloadRow(70, raw))
	}

	// An unread response larger than the socket buffers keeps the real
	// listener's only query slot occupied through delivery.
	dialer := net.Dialer{
		Timeout: time.Second,
		Control: func(_, _ string, socket syscall.RawConn) error {
			var optionErr error
			controlErr := socket.Control(func(fd uintptr) {
				optionErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
			})
			return errors.Join(controlErr, optionErr)
		},
	}
	slow := serviceClient{base: client.base, http: &http.Client{
		Timeout: 10 * time.Second, Transport: &http.Transport{DialContext: dialer.DialContext, DisableKeepAlives: true},
	}}
	defer slow.http.CloseIdleConnections()
	path := sharedTimelineURL + "?start=" + sharedTimelineStart + "&end=2026-01-02T00:01:00Z&key=user&value=ana"
	func() {
		query := "/projects/b/query?start=2026-01-02T00:01:00Z&end=2026-01-02T00:02:00Z&limit=12"
		resp := sharedTimelineRequest(t, slow, http.MethodGet, query, "reader", "")
		defer func() {
			if err := resp.Body.Close(); err != nil {
				t.Error(err)
			}
		}()
		if resp.StatusCode != 200 || resp.ContentLength < 12*lineBytes {
			t.Fatalf("slow query = %d with Content-Length %d", resp.StatusCode, resp.ContentLength)
		}
		if body := sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", 503); body != "query capacity exhausted\n" {
			t.Fatalf("occupied query slot response = %q", body)
		}
		sharedTimelineResponse(t, client, http.MethodGet, sharedTimelineURL, "reader", "", 200)
	}()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		resp := sharedTimelineRequest(t, client, http.MethodGet, path, "reader", "")
		body := string(serviceResponse(t, resp))
		if resp.StatusCode == 200 && strings.Contains(body, "user=ana a-entry") {
			return
		}
		if resp.StatusCode != 503 || body != "query capacity exhausted\n" {
			t.Fatalf("after query disconnect: %d %.2000s", resp.StatusCode, body)
		}
		select {
		case <-ctx.Done():
			t.Fatal("project query still holds admission after disconnect")
		case <-tick.C:
		}
	}
}

func TestSharedProjectTimelineBrowser(t *testing.T) {
	python := os.Getenv("BOG_TEST_PLAYWRIGHT_PYTHON")
	if python == "" {
		var err error
		python, err = exec.LookPath("/opt/bog-playwright/bin/python3")
		if err != nil {
			t.Skip("Playwright unavailable. Set BOG_TEST_PLAYWRIGHT_PYTHON to its Python executable.")
		}
	}
	chromium := os.Getenv("BOG_TEST_CHROMIUM")
	if chromium == "" {
		var err error
		chromium, err = exec.LookPath("chromium")
		if err != nil {
			t.Skip("Chromium unavailable. Set BOG_TEST_CHROMIUM to its executable path.")
		}
	}
	client := startSharedTimelineTestServer(t)
	ingestSharedTimelineRows(t, client, "a",
		projectDownloadRow(1, "\n  db queue <b>& café\r\t "),
		projectDownloadRow(4, "app request_id=r-7 job=sync"),
		projectDownloadRow(7, "db sync \x00done"))
	ingestSharedTimelineRows(t, client, "b",
		projectDownloadRow(2, "edge upstream ready"),
		projectDownloadRow(3, `192.0.2.8 - - [02/Jan/2026:00:00:03 +0000] "GET /jobs?request_id=r-7 HTTP/1.1" 503 91`),
		projectDownloadRow(6, "edge upstream retry"))
	ingestSharedTimelineRows(t, client, "c", projectDownloadRow(5, "private request_id=r-7"))

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", sharedTimelineBrowser, chromium, client.base)
	cmd.WaitDelay = time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("shared timeline browser: %v (context: %v)\n%s", err, ctx.Err(), out)
	} else {
		t.Logf("Chromium observations:\n%s", out)
	}
}

const sharedTimelineBrowser = `
import base64
import json
import os
from pathlib import Path
import sys
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from playwright.sync_api import expect, sync_playwright

chromium, origin = sys.argv[1:]
path = "/projects/timeline"
a = "app request_id=r-7 job=sync"
b = '192.0.2.8 - - [02/Jan/2026:00:00:03 +0000] "GET /jobs?request_id=r-7 HTTP/1.1" 503 91'
new = "edge request_id=r-7 retry=2"
a_previous = "\n  db queue <b>& café\r\t "
a_next = "db sync \x00done"
changed_next = " \t<next>&\x00 café\r\n "
changed_previous = "\n <previous>&\r\t "
artifact_dir = Path(os.environ.get("BOG_UI_ARTIFACTS_DIR", "."))
save_artifacts = "BOG_UI_ARTIFACTS_DIR" in os.environ and artifact_dir.is_dir()
observations = {}

def ingest(project, second, line):
    auth = "Basic " + base64.b64encode(b"writer:writer").decode()
    batch = json.dumps({"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}) + "\n"
    request = Request(origin + f"/projects/{project}/ingest", data=batch.encode(),
                      headers={"Authorization": auth, "Content-Type": "application/x-ndjson"})
    with urlopen(request, timeout=5) as response:
        assert response.status == 204 and response.read() == b""

def check_context(row, expected, opened):
    context = row.locator("details .timeline-neighbors")
    expect(row.locator("pre")).to_have_count(1)
    expect(context.locator("th")).to_have_text(list(expected))
    lines = context.locator(".timeline-context-line")
    assert lines.all_text_contents() == list(expected.values())
    expect(lines.locator("*")).to_have_count(0)
    for line in lines.all():
        if opened:
            expect(line).to_be_visible()
        else:
            expect(line).to_be_hidden()

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--no-sandbox"], timeout=10000)
    try:
        for label, width, height in [("desktop", 1280, 800), ("mobile", 390, 844)]:
            ctx = browser.new_context(viewport={"width": width, "height": height},
                                      http_credentials={"username": "reader", "password": "reader", "origin": origin})
            page = ctx.new_page()
            page.set_default_timeout(8000)
            page_errors, console_errors = [], []
            page.on("pageerror", lambda error: page_errors.append(str(error)))
            page.on("console", lambda message: console_errors.append(message.text) if message.type == "error" else None)
            assert page.goto(origin + "/").status == 200
            page.get_by_role("link", name="Incident timeline").click()
            expect(page).to_have_url(origin + path)
            page.get_by_label("Start (UTC)").fill("2026-01-02T00:00:00Z")
            page.get_by_label("Identifier").select_option("request")
            page.get_by_label("Value").fill("r-7")
            page.get_by_role("button", name="Search timeline").click()
            expect(page.get_by_role("link", name="Bog home")).to_have_attribute("href", "/")
            results = page.locator("#timeline-results")
            rows = results.locator("article[data-row-id]")
            raw_matches = rows.locator(".timeline-raw-block:not(.timeline-context) pre")
            expected_lines = [b, a] if label == "desktop" else [b, a, new]
            expected_projects = ["b", "a"] if label == "desktop" else ["b", "a", "b"]
            expect(raw_matches).to_have_text(expected_lines)
            expect(rows.locator(".timeline-project strong")).to_have_text(expected_projects)
            ids = rows.evaluate_all("(rows) => rows.map(row => row.dataset.rowId)")
            assert len(set(ids)) == len(ids) and all(x.startswith(p + "/") for x, p in zip(ids, expected_projects))
            expect(rows.nth(0).locator("time")).to_have_text("2026-01-02T00:00:03Z")
            expect(rows.nth(1).locator("time")).to_have_text("2026-01-02T00:00:04Z")
            expect(rows.nth(0).locator("dd")).to_have_text(["4002", "192.0.2.8", "GET", "/jobs", "503"])
            details = rows.nth(1).locator("details")
            summary = details.locator("summary")
            check_context(rows.nth(0), {"Previous": "edge upstream ready", "Next": "edge upstream retry"}, False)
            expected_a = {"Previous": a_previous, "Next": a_next if label == "desktop" else changed_next}
            check_context(rows.nth(1), expected_a, False)
            summary.click()
            check_context(rows.nth(1), expected_a, True)

            original_url = page.url
            refreshed = []
            def first_refresh(route):
                refreshed.append(route.request.url)
                if label == "desktop":
                    route.fulfill(status=503, content_type="text/plain", body="query capacity exhausted\n")
                else:
                    response = route.fetch(timeout=5000)
                    content = response.text().replace('class="timeline-neighbors"', 'class="incomplete"', 1)
                    route.fulfill(response=response, body=content)
            page.route(original_url, first_refresh, times=1)
            page.get_by_role("button", name="Watch", exact=True).click()
            expect(page.get_by_role("status")).to_contain_text("refresh failed")
            assert refreshed == [original_url]
            assert rows.evaluate_all("(rows) => rows.map(row => row.dataset.rowId)") == ids
            check_context(rows.nth(1), expected_a, True)
            summary.focus()
            if label == "desktop":
                ingest("b", 8, new)
                ingest("a", 4, changed_next)
                expected_a["Next"] = changed_next
                expected_error = "Failed to load resource: the server responded with a status of 503"
                console_errors[:] = [msg for msg in console_errors if not msg.startswith(expected_error)]
            else:
                ingest("a", 3, changed_previous)
                expected_a["Previous"] = changed_previous
            expect(raw_matches).to_have_text([b, a, new])
            page.wait_for_function("""expected => JSON.stringify(Array.from(document.querySelectorAll(
                'article[data-project="a"] details .timeline-context-line'), line => line.textContent
            )) === JSON.stringify(expected)""", arg=list(expected_a.values()))
            check_context(rows.nth(1), expected_a, True)
            check_context(rows.last, {"Previous": "edge upstream retry"}, False)
            assert details.evaluate("node => node.open")
            expect(summary).to_be_focused()
            assert rows.evaluate_all("(rows) => rows.map(row => row.dataset.rowId)")[:len(ids)] == ids
            expect(results.locator('[data-project="c"]')).to_have_count(0)
            assert "private request_id" not in results.text_content()
            expect(page.get_by_role("status")).to_have_text("Watching")
            page.get_by_role("button", name="Stop Watch").click()
            expect(page.get_by_role("status")).to_have_text("Stopped")

            # Check the open-ended layout and native bounded form submission.
            viewport = page.evaluate("() => [window.innerWidth, document.documentElement.scrollWidth]")
            assert viewport == [width, width], (label, viewport)
            if save_artifacts:
                page.screenshot(path=str(artifact_dir / f"shared-timeline-{label}.png"), full_page=True)
            page.get_by_label("End (UTC)").fill("2026-01-02T00:00:08Z")
            page.get_by_role("button", name="Search timeline").click()
            expect(raw_matches).to_have_text([b, a])
            assert parse_qs(urlsplit(page.url).query)["end"] == ["2026-01-02T00:00:08Z"]
            assert not page_errors and not console_errors, (label, page_errors, console_errors)
            observations[label] = {"viewport": viewport, "pageErrors": page_errors, "consoleErrors": console_errors}
            ctx.close()
    finally:
        browser.close()

if save_artifacts:
    (artifact_dir / "shared-timeline.json").write_text(json.dumps(observations, indent=2), encoding="utf-8")
print(json.dumps(observations))
`
