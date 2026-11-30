//go:build linux

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestShippedIncidentReport(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".")
	build.WaitDelay = 2 * time.Second
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	t.Run("HTTP", func(t *testing.T) {
		client, p := startTimelineTestServer(t, binary)
		for _, tc := range []struct{ method, path, allow string }{
			{http.MethodGet, "/timeline/report", "POST"},
			{http.MethodPost, "/timeline", "GET"},
			{http.MethodPost, "/query", "GET, DELETE"},
		} {
			headers, _ := client.expectResponse(t, tc.method, tc.path, "", http.StatusMethodNotAllowed)
			if got := headers.Get("Allow"); got != tc.allow {
				t.Errorf("%s %s Allow = %q, want %q", tc.method, tc.path, got, tc.allow)
			}
		}
		start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		rows := make([]store.Row, 101)
		for i := range rows {
			rows[i] = store.Row{TS: start, Line: fmt.Sprintf("host=edge-01 row=%03d", i)}
		}
		ingestTimelineTestRows(t, client, rows[:100]...)
		filter := timelineTestBounds(start, start.Add(time.Second))
		filter.Set("key", "host")
		filter.Set("value", "edge-01")
		post := func(status int) (http.Header, string) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, client.base+"/timeline/report", strings.NewReader(filter.Encode()))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			resp, err := client.http.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body := string(serviceResponse(t, resp))
			if resp.StatusCode != status {
				t.Fatalf("report returned HTTP %d, want %d: %s", resp.StatusCode, status, body)
			}
			return resp.Header, body
		}
		headers, body := post(http.StatusBadRequest)
		if headers.Get("Content-Disposition") != "" || !strings.Contains(body, "select at least one") {
			t.Fatalf("empty selection = %v %q", headers, body)
		}
		page := client.expect(t, http.MethodGet, "/timeline?"+filter.Encode(), "", http.StatusOK)
		inputs := regexp.MustCompile(`name="row" value="([^"]+)"`).FindAllSubmatch(page, -1)
		if len(inputs) != 100 {
			t.Fatalf("found %d checkboxes, want 100", len(inputs))
		}
		first, second := string(inputs[0][1]), string(inputs[1][1])
		ingestTimelineTestRows(t, client, rows[100])
		filter["row"] = []string{second, first}
		headers, body = post(http.StatusConflict)
		if headers.Get("Content-Disposition") != "" || !strings.Contains(body, "fresh selection") {
			t.Fatalf("stale selection = %v %q", headers, body)
		}
		filter.Set("row", second)
		headers, body = post(http.StatusOK)
		if headers.Get("Content-Disposition") != `attachment; filename="incident-report.html"` {
			t.Fatalf("report response headers: %v", headers)
		}
		// The evicted row still supplies context. Selection membership applies
		// only to matches, while context follows the unfiltered snapshot.
		for _, i := range []int{0, 1, 2} {
			if !strings.Contains(body, "<pre>"+rows[i].Line+"</pre>") {
				t.Errorf("report missing row %d: %s", i, body)
			}
		}
		stopTimelineTestServer(t, p)
	})

	t.Run("Browser", func(t *testing.T) {
		python, chromium := os.Getenv("BOG_TEST_PLAYWRIGHT_PYTHON"), os.Getenv("BOG_TEST_CHROMIUM")
		if python == "" {
			var err error
			python, err = exec.LookPath("/opt/bog-playwright/bin/python3")
			if err != nil {
				t.Skip("Playwright unavailable")
			}
		}
		if chromium == "" {
			var err error
			chromium, err = exec.LookPath("chromium")
			if err != nil {
				t.Skip("Chromium unavailable")
			}
		}
		client, p := startTimelineTestServer(t, binary)
		filter := url.Values{"start": {"2026-01-02T00:00:00Z"}, "end": {""}, "key": {"request"}, "value": {"r+&%界"}}
		destination := t.TempDir()
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		run := func(stage string) {
			t.Helper()
			cmd := exec.CommandContext(ctx, python, "-c", shippedTimelineReportDriver, chromium, client.base, filter.Encode(), destination, stage)
			cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
			cmd.WaitDelay = 4 * time.Second
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s incident report in Chromium: %v (context: %v)\n%s", stage, err, ctx.Err(), out)
			}
		}
		run("download")
		stopTimelineTestServer(t, p)
		run("open")
	})
}

const shippedTimelineReportDriver = `
import json
import os
import signal
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

chromium, origin, query, destination, stage = sys.argv[1:]
artifact_dir = Path(os.environ.get("BOG_UI_ARTIFACTS_DIR") or destination)
timeline = origin + "/timeline?" + query
rows = "#timeline-results > article"
report_file = Path(destination) / "incident-report.html"
no_script_file = Path(destination) / "no-script.html"
stamp = lambda second: f"2026-01-02T00:00:0{second}Z"
initial = '192.0.2.7 - - [02/Jan/2026:00:00:03 +0000] "GET /orders?request_id=r%2B%26%25%E7%95%8C HTTP/1.1" 503 531'
backfill = '\n  request_id=r+&%界 phase=queued <b>rétry</b> \r\n'
neighbor = '\ufeff\nprevious \x00<script>alert("literal")</script> & "🦉"\r\n' + "x" * 540
tied = '\nrequest_id=r+&%界 phase=tied \x00<b>rétry</b>\r\n'
after = '\nnext \x00<img src="https://example.invalid/pixel"> 🦉\r\n'
filters = {"start": stamp(0), "end": "", "key": "request", "value": "r+&%界"}

def terminate(signum, frame):
    raise SystemExit(128 + signum)

signal.signal(signal.SIGTERM, terminate)

def report_form(page, count):
    form = page.locator('form[method="post"][action="/timeline/report"]')
    expect(form).to_have_count(1)
    expect(form.locator('input[type="hidden"]')).to_have_count(len(filters))
    for name, value in filters.items():
        control = form.locator(f'input[type="hidden"][name="{name}"]')
        expect(control).to_have_count(1)
        expect(control).to_have_value(value)
    expect(form.locator('input[type="checkbox"][name="row"]')).to_have_count(count)
    expect(form.locator('.timeline-context input')).to_have_count(0)
    return form

def edit_search(page):
    search = page.locator('form[method="get"][action="/timeline"]')
    search.get_by_label("Start (UTC)").fill(stamp(4))
    search.get_by_label("End (UTC)").fill(stamp(5))
    search.get_by_label("Identifier").select_option("host")
    search.get_by_label("Value").fill("unsubmitted")

def submit_search(page):
    with page.expect_navigation() as navigation:
        page.get_by_role("button", name="Search timeline").click()
    assert navigation.value.status == 200
    actual = parse_qs(urlsplit(page.url).query)
    assert actual == {"start": [stamp(4)], "end": [stamp(5)], "key": ["host"], "value": ["unsubmitted"]}, actual

def download_report(page, form, path):
    with page.expect_download() as download_event:
        form.get_by_role("button", name="Download incident report").click()
    download = download_event.value
    assert download.suggested_filename == report_file.name, download.suggested_filename
    download.save_as(path)

def collect_errors(page, errors):
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)

def ingest(page, *entries):
    body = "".join(json.dumps({"ts": stamp(second), "line": line}) + "\n" for second, line in entries)
    response = page.request.post(origin + "/ingest", data=body,
                                 headers={"Content-Type": "application/x-ndjson"}, timeout=5000)
    assert response.status == 204, (response.status, response.text())

def download_reports(browser):
    with browser.new_context(viewport={"width": 1280, "height": 800}, accept_downloads=True) as live:
        page = live.new_page()
        page.set_default_timeout(6000)
        errors = []
        collect_errors(page, errors)

        ingest(page, (3, initial))
        response = page.goto(timeline)
        assert response.status == 200, response.status
        form = report_form(page, 1)
        selected = page.locator(rows).first
        stable_id = selected.get_attribute("data-row-id")
        selected = page.locator(f'{rows}[data-row-id="{stable_id}"]')
        match = selected.locator(".timeline-raw-block:not(.timeline-context)")
        checkbox = match.get_by_role("checkbox", name="Include in report")
        checkbox.check()
        token = checkbox.get_attribute("value")
        selected.get_by_text("Details", exact=True).click()
        match.evaluate("row => { window.originalMatch = row; }")

        page.get_by_role("button", name="Watch", exact=True).click()
        expect(page.get_by_role("status")).to_have_text("Watching")
        checkbox.focus()
        ingest(page, (1, backfill), (2, neighbor), (3, tied), (4, after))
        expect(page.locator(rows + " time")).to_have_text([stamp(1), stamp(3), stamp(3)], timeout=10000)
        report_form(page, 3)
        expect(checkbox).to_be_checked()
        expect(checkbox).to_be_focused()
        expect(checkbox).to_have_value(token)
        expect(selected.locator("details")).to_have_js_property("open", True)
        assert match.evaluate("row => row === window.originalMatch"), "context repair remounted Match"
        context_lines = selected.locator(".timeline-context pre")
        expect(context_lines).to_have_count(2)
        assert context_lines.first.text_content().startswith("\ufeff\nprevious ")
        assert context_lines.last.text_content().startswith("\nrequest_id=r+&%界 ")
        assert match.locator("pre").text_content() == initial
        expect(page.locator(rows).last.locator(".timeline-raw-block:not(.timeline-context) pre")).to_contain_text("phase=tied")
        for index in (0, 2):
            new = page.locator(rows).nth(index).locator(".timeline-raw-block:not(.timeline-context)")
            new_checkbox = new.get_by_role("checkbox", name="Include in report")
            expect(new_checkbox).not_to_be_checked()
            new_checkbox.check()
        page.get_by_role("button", name="Stop Watch").click()
        if artifact_dir.is_dir():
            page.screenshot(path=artifact_dir / "05-timeline-report-selection.png")
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        if artifact_dir.is_dir():
            page.screenshot(path=artifact_dir / "05-timeline-report-selection-mobile.png")
        page.set_viewport_size({"width": 1280, "height": 800})

        edit_search(page)
        report_form(page, 3)
        data = form.evaluate("(form) => Array.from(new FormData(form).entries())")
        assert {name: value for name, value in data if name != "row"} == filters, data
        tokens = [value for name, value in data if name == "row"]
        assert len(set(tokens)) == 3 and tokens[1] == token, data
        download_report(page, form, report_file)
        submit_search(page)
        assert not errors, errors

    with browser.new_context(java_script_enabled=False, accept_downloads=True) as no_script:
        page = no_script.new_page()
        page.set_default_timeout(6000)
        response = page.goto(timeline)
        assert response.status == 200, response.status
        form = report_form(page, 3)
        for row in page.locator(rows).all():
            expect(row.locator("tr:not(.timeline-context) input[name=row]")).to_have_count(1)
        page.locator(rows).last.locator("tr:not(.timeline-context) input[name=row]").check()
        edit_search(page)
        report_form(page, 3)
        download_report(page, form, no_script_file)
        submit_search(page)

def check_watch_selection(browser):
    with browser.new_context(accept_downloads=True) as live:
        page = live.new_page()
        page.set_default_timeout(6000)
        errors = []
        collect_errors(page, errors)
        page.goto(timeline)
        form = report_form(page, 3)
        options = form.get_by_role("checkbox", name="Include in report")
        original_rows = page.locator(rows)
        evicted = original_rows.nth(0).get_attribute("data-row-id")
        surviving = original_rows.nth(2).get_attribute("data-row-id")
        survivor = page.locator(f'{rows}[data-row-id="{surviving}"]')
        surviving_checkbox = survivor.get_by_role("checkbox")
        surviving_token = surviving_checkbox.get_attribute("value")
        options.nth(0).check()
        surviving_checkbox.check()
        expect(form.locator('input[name="row"]:checked')).to_have_count(2)
        page.get_by_role("button", name="Watch", exact=True).click()
        surviving_checkbox.focus()
        ingest(page, *((4, f"request_id=r+&%界 batch={i:03d}") for i in range(98)))
        expect(page.locator(rows)).to_have_count(100, timeout=10000)
        expect(page.locator(f'{rows}[data-row-id="{evicted}"]')).to_have_count(0)
        expect(surviving_checkbox).to_have_value(surviving_token)
        expect(surviving_checkbox).to_be_focused()
        prompt = form.locator('[aria-live="polite"]')
        button = form.get_by_role("button", name="Download incident report")
        checked = form.locator('input[name="row"]:checked')

        def expect_reselection():
            expect(checked).to_have_count(0)
            expect(prompt).to_contain_text("Select entries again")
            expect(button).to_be_disabled()
            assert form.evaluate("""form => {
                let prevented = false;
                form.addEventListener('submit', event => { prevented = event.defaultPrevented; }, {once: true});
                form.requestSubmit();
                return prevented;
            }"""), "report submission was not prevented"

        expect_reselection()
        ingest(page, (5, "request_id=r+&%界 phase=refresh"))
        expect(page.locator(rows).last.locator("time")).to_have_text(stamp(5))
        expect_reselection()
        surviving_checkbox.check()
        expect(checked).to_have_count(1)
        expect(prompt).to_be_empty()
        expect(button).to_be_enabled()
        with page.expect_download() as event:
            button.click()
        assert event.value.suggested_filename == report_file.name

        # A complete refresh can also invalidate an opaque token while both
        # checked identities are still present.
        surviving_checkbox.uncheck()
        latest = page.locator(rows).last
        latest_id = latest.get_attribute("data-row-id")
        latest = page.locator(f'{rows}[data-row-id="{latest_id}"]').get_by_role("checkbox")
        latest.check()
        options.nth(98).check()
        expect(checked).to_have_count(2)
        old_token = latest.get_attribute("value")
        replacement = ("1" if old_token[0] == "0" else "0") + old_token[1:]

        def replace_token(route):
            response = route.fetch(timeout=5000)
            if response.status == 200:
                body = response.text()
                field = f'name="row" value="{old_token}"'
                assert body.count(field) == 1, field
                route.fulfill(response=response, body=body.replace(field, f'name="row" value="{replacement}"'))
            else:
                route.fulfill(response=response)

        page.route(lambda url: "/timeline/watch?" in url, replace_token)
        ingest(page, (6, "request_id=r+&%界 phase=token-change"))
        expect(latest).to_have_value(replacement)
        expect_reselection()
        assert not errors, errors

def inspect_reports(browser):
    tied_context = [["Previous", initial], ["Match", tied], ["Next", after]]
    for width, height in [(1280, 800), (390, 844)]:
        with browser.new_context(viewport={"width": width, "height": height}, offline=True) as offline:
            offline.route("http://**/*", lambda route: route.abort())
            offline.route("https://**/*", lambda route: route.abort())
            for path, times, contexts in [
                (report_file, [stamp(1), stamp(3), stamp(3)], [
                    [["Match", backfill], ["Next", neighbor]],
                    [["Previous", neighbor], ["Match", initial], ["Next", tied]],
                    tied_context,
                ]),
                (no_script_file, [stamp(3)], [tied_context]),
            ]:
                saved = offline.new_page()
                try:
                    requests, errors = [], []
                    saved.on("request", lambda request: requests.append(request.url))
                    collect_errors(saved, errors)
                    saved.goto(path.as_uri())
                    expect(saved.get_by_role("heading", name="Incident report", exact=True)).to_be_visible()
                    expect(saved.locator("article time")).to_have_text(times)
                    actual = saved.locator("article").evaluate_all("""articles => articles.map(
                        article => Array.from(article.querySelectorAll('tr'),
                            tr => [tr.querySelector('th').textContent, tr.querySelector('pre').textContent]))""")
                    assert actual == contexts, actual
                    expect(saved.locator("link, img, iframe, pre *")).to_have_count(0)
                    expect(saved.locator("script")).to_have_count(1)
                    assert requests == [path.as_uri()], requests
                    assert saved.evaluate("document.documentElement.scrollWidth === innerWidth")
                    assert not errors, errors
                    if path == report_file:
                        fields = saved.locator("article").nth(1)
                        for name, value in {"class_uid": "4002", "http_request.url.path": "/orders",
                                            "http_response.code": "503", "src_endpoint.ip": "192.0.2.7"}.items():
                            expect(fields.locator("dt").get_by_text(name, exact=True).locator("xpath=following-sibling::dd[1]")).to_have_text(value)
                        if artifact_dir.is_dir():
                            saved.screenshot(path=artifact_dir / f"06-incident-report-{width}.png")
                finally:
                    saved.close()

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--disable-dev-shm-usage"])
    try:
        if stage == "download":
            download_reports(browser)
            check_watch_selection(browser)
        else:
            inspect_reports(browser)
    finally:
        browser.close()
`
