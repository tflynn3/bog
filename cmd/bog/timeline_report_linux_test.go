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
	"testing"
	"time"

	"bog/internal/store"
)

func TestShippedIncidentReport(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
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
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, python, "-c", shippedTimelineReportDriver, chromium, client.base, filter.Encode(), t.TempDir())
		cmd.WaitDelay = 2 * time.Second
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("download and open incident report in Chromium: %v (context: %v)\n%s", err, ctx.Err(), out)
		}
		stopTimelineTestServer(t, p)
	})
}

const shippedTimelineReportDriver = `
import json
import os
import sys
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

chromium, origin, query, destination = sys.argv[1:]
artifact_dir = Path(os.environ.get("BOG_UI_ARTIFACTS_DIR") or destination)
timeline = origin + "/timeline?" + query
rows = "#timeline-results > article"
report_file = Path(destination) / "incident-report.html"
stamp = lambda second: f"2026-01-02T00:00:0{second}Z"
initial = '192.0.2.7 - - [02/Jan/2026:00:00:03 +0000] "GET /orders?request_id=r%2B%26%25%E7%95%8C HTTP/1.1" 503 531'
backfill = "  request_id=r+&%界 phase=queued  "
neighbor = '\nnonmatching <script>alert("literal")</script> & "quotes"\r\n' + "x" * 540

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--disable-dev-shm-usage"])
    try:
        page = browser.new_page(viewport={"width": 1280, "height": 800}, accept_downloads=True)
        page.set_default_timeout(6000)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)

        def ingest(*entries):
            body = "".join(json.dumps({"ts": stamp(second), "line": line}) + "\n" for second, line in entries)
            response = page.request.post(origin + "/ingest", data=body, headers={"Content-Type": "application/x-ndjson"})
            assert response.status == 204, (response.status, response.text())

        ingest((3, initial))
        response = page.goto(timeline)
        assert response.status == 200, response.status
        form = page.locator('form[method="post"][action="/timeline/report"]')
        expect(form).to_have_count(1)
        selected = page.locator(rows).filter(has=page.locator(f'time[datetime="{stamp(3)}"]'))
        checkbox = selected.get_by_role("checkbox", name="Include in report")
        checkbox.check()
        token = checkbox.get_attribute("value")
        selected.get_by_text("Details", exact=True).click()

        page.get_by_role("button", name="Watch", exact=True).click()
        expect(page.get_by_role("status")).to_have_text("Watching")
        ingest((1, backfill), (2, neighbor))
        expect(page.locator(rows + " time")).to_have_text([stamp(1), stamp(3)], timeout=10000)
        expect(checkbox).to_be_checked()
        expect(checkbox).to_have_value(token)
        expect(selected.locator("details")).to_have_js_property("open", True)
        first = page.locator(rows).first.get_by_role("checkbox", name="Include in report")
        expect(first).not_to_be_checked()
        first.check()
        page.get_by_role("button", name="Stop Watch").click()
        if artifact_dir.is_dir():
            page.screenshot(path=artifact_dir / "05-timeline-report-selection.png")
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        if artifact_dir.is_dir():
            page.screenshot(path=artifact_dir / "05-timeline-report-selection-mobile.png")
        page.set_viewport_size({"width": 1280, "height": 800})

        # Editing the search form does not change the displayed snapshot's filter.
        page.get_by_label("Value", exact=True).fill("unsubmitted")
        data = form.evaluate("(form) => Array.from(new FormData(form).entries())")
        assert dict(data) == {"start": stamp(0), "end": "", "key": "request", "value": "r+&%界", "row": token}, data
        assert data.count(["row", token]) == 1 and sum(name == "row" for name, _ in data) == 2, data
        with page.expect_download() as download_event:
            form.get_by_role("button", name="Download incident report").click()
        download = download_event.value
        assert download.suggested_filename == report_file.name, download.suggested_filename
        download.save_as(report_file)
        assert not errors, errors

        for width, height in [(1280, 800), (390, 844)]:
            with browser.new_context(viewport={"width": width, "height": height}, offline=True) as offline:
                saved = offline.new_page()
                requests = []
                saved.on("request", lambda request: requests.append(request.url))
                saved.on("pageerror", lambda error: errors.append(str(error)))
                saved.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
                saved.goto(report_file.as_uri())
                expect(saved.get_by_role("heading", name="Incident report", exact=True)).to_be_visible()
                expect(saved.locator("article time")).to_have_text([stamp(1), stamp(3)])
                assert saved.locator("article").evaluate_all("""articles => articles.map(
                    article => Array.from(article.querySelectorAll('tr'),
                        tr => [tr.querySelector('th').textContent, tr.querySelector('pre').textContent]))""") == [
                    [["Match", backfill], ["Next", neighbor]],
                    [["Previous", neighbor], ["Match", initial]]
                ]
                fields = saved.locator("article").last
                for name, value in {"class_uid": "4002", "http_response.code": "503", "src_endpoint.ip": "192.0.2.7"}.items():
                    expect(fields.locator("dt").get_by_text(name, exact=True).locator("xpath=following-sibling::dd[1]")).to_have_text(value)
                expect(saved.locator("script, link, img, iframe")).to_have_count(0)
                assert requests == [report_file.as_uri()], requests
                assert saved.evaluate("document.documentElement.scrollWidth === innerWidth")
                assert not errors, errors
                if artifact_dir.is_dir():
                    saved.screenshot(path=artifact_dir / f"06-incident-report-{width}.png")

        # The static form also submits the filter when scripting is disabled.
        with browser.new_context(java_script_enabled=False, accept_downloads=True) as no_script:
            page = no_script.new_page()
            response = page.goto(timeline)
            assert response.status == 200, response.status
            page.locator(rows).last.get_by_role("checkbox", name="Include in report").check()
            with page.expect_download() as download_event:
                page.get_by_role("button", name="Download incident report").click()
            assert download_event.value.suggested_filename == report_file.name
    finally:
        browser.close()
`
