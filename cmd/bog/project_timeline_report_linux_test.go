//go:build linux

package main

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

const sharedTimelineReportFixture = `{"projects":["a","b","c"],"accounts":{
	"writer":{"password":"writer","grants":{"a":["send"],"b":["send"],"c":["send"]}},
	"lead":{"password":"lead","grants":{"a":["search","export"],"b":["search","export"],"c":["search","export"]}},
	"analyst":{"password":"analyst","grants":{"a":["search","export"],"b":["search","export"],"c":["search"]}},
	"mixed":{"password":"mixed","grants":{"a":["search","export"],"b":["search"],"c":["export"]}}
}}`

func TestSharedProjectTimelineReportListener(t *testing.T) {
	client, p := startSharedTimelineFixtureServer(t, sharedTimelineReportFixture)
	for _, project := range []string{"a", "b", "c"} {
		ingestSharedTimelineRows(t, client, project, projectDownloadRow(1, project+" user=ana role=worker"))
	}
	filter := url.Values{"start": {sharedTimelineStart}, "key": {"user"}, "value": {"ana"}}
	const reportPath = sharedTimelineURL + "/report"
	tokenInput := regexp.MustCompile(`name="row" value="([^"]+)" form="timeline-report-form"`)
	page := func(account string, want int) (string, [][]string) {
		t.Helper()
		body := sharedTimelineResponse(t, client, http.MethodGet, sharedTimelineURL+"?"+filter.Encode(), account, "", 200)
		tokens := tokenInput.FindAllStringSubmatch(body, -1)
		if len(tokens) != want {
			t.Fatalf("%s: found %d selections, want %d: %s", account, len(tokens), want, body)
		}
		return body, tokens
	}
	_, lead := page("lead", 3)
	body, mixed := page("mixed", 1)
	if !strings.Contains(body, "b user=ana role=worker") || strings.Contains(body, "c user=ana role=worker") {
		t.Fatal("mixed timeline must contain b and exclude c")
	}
	for _, tc := range []struct {
		method, account, allow string
		status                 int
	}{
		{http.MethodPost, "", "", 401},
		{http.MethodGet, "mixed", "POST", 405},
	} {
		resp := sharedTimelineRequest(t, client, tc.method, reportPath, tc.account, "")
		body := serviceResponse(t, resp)
		if resp.StatusCode != tc.status || resp.Header.Get("Allow") != tc.allow || resp.Header.Get("Content-Disposition") != "" {
			t.Fatalf("%s report = %d %v %q", tc.method, resp.StatusCode, resp.Header, body)
		}
	}
	for _, tc := range []struct {
		value, borrowed, diagnostic string
		status                      int
	}{
		{"ana", lead[1][1], "forbidden\n", 403},
		{"ana", lead[2][1], "forbidden\n", 403},
		{"nobody", "", "timeline results changed; search again and make a fresh selection\n", 409},
	} {
		filter.Set("value", tc.value)
		filter.Set("row", mixed[0][1])
		if tc.borrowed != "" {
			filter.Add("row", tc.borrowed)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, client.base+reportPath, strings.NewReader(filter.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth("mixed", "mixed")
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body := string(serviceResponse(t, resp))
		if resp.StatusCode != tc.status || resp.Header.Get("Content-Disposition") != "" || body != tc.diagnostic {
			t.Fatalf("report = %d %v %q, want %d %q", resp.StatusCode, resp.Header, body, tc.status, tc.diagnostic)
		}
	}
	stopTimelineTestServer(t, p)
}

func TestSharedProjectTimelineReportBrowser(t *testing.T) {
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
	client, p := startSharedTimelineFixtureServer(t, sharedTimelineReportFixture)
	ingestSharedTimelineRows(t, client, "a",
		projectDownloadRow(1, "a before <b>&"), projectDownloadRow(2, "a user=ana action=deploy"),
		projectDownloadRow(3, "a after\x00 café"), projectDownloadRow(4, "a user=ana action=retry"))
	ingestSharedTimelineRows(t, client, "b",
		projectDownloadRow(1, "b before <b>&"),
		projectDownloadRow(2, "Jan  2 00:00:02 edge-b sshd[42]: Accepted password for ana from 192.0.2.42 port 2222 ssh2"),
		projectDownloadRow(3, "b after"))
	ingestSharedTimelineRows(t, client, "c",
		projectDownloadRow(1, "c before"), projectDownloadRow(2, "c user=ana action=deploy"), projectDownloadRow(3, "c after"))
	file := filepath.Join(t.TempDir(), "incident-report.html")
	run := func(stage string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, python, "-u", "-c", sharedTimelineReportBrowser, chromium, client.base, file, stage)
		cmd.WaitDelay = time.Second
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("shared report browser (%s): %v (context %v)\n%s", stage, err, ctx.Err(), out)
		}
		t.Logf("Chromium completed the shared report %s stage", stage)
	}
	run("download")
	stopTimelineTestServer(t, p)
	run("offline")
}

const sharedTimelineReportBrowser = `
import base64
import json
import os
from pathlib import Path
import sys
from urllib.request import Request, urlopen

from playwright.sync_api import expect, sync_playwright

chromium, origin, report_file, stage = sys.argv[1:]
report_file = Path(report_file)
artifact_dir = Path(os.environ.get("BOG_UI_ARTIFACTS_DIR", "."))
save_artifacts = "BOG_UI_ARTIFACTS_DIR" in os.environ and artifact_dir.is_dir()
match_a = "a user=ana action=deploy"
match_b = "Jan  2 00:00:02 edge-b sshd[42]: Accepted password for ana from 192.0.2.42 port 2222 ssh2"
stamp = "2026-01-02T00:00:02Z"
inputs = 'input[name="row"]'
report_selector = "#timeline-report-form"

def ingest(project, second, lines):
    auth = "Basic " + base64.b64encode(b"writer:writer").decode()
    batch = "".join(json.dumps({"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}) + "\n" for line in lines)
    request = Request(origin + f"/projects/{project}/ingest", data=batch.encode(),
                      headers={"Authorization": auth, "Content-Type": "application/x-ndjson"})
    with urlopen(request, timeout=5) as response:
        assert response.status == 204 and response.read() == b""

def monitor(page):
    page.set_default_timeout(8000)
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
    return errors

def screenshot(page, name, width):
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth"), width
    if save_artifacts:
        page.screenshot(path=artifact_dir / f"{name}-{width}.png", full_page=True)

def download(browser):
    with browser.new_context(http_credentials={"username": "analyst", "password": "analyst", "origin": origin},
                             viewport={"width": 1280, "height": 800}, accept_downloads=True) as ctx:
        page = ctx.new_page()
        errors = monitor(page)
        assert page.goto(origin + "/projects/timeline?start=2026-01-02T00:00:00Z&key=user&value=ana").status == 200
        form = page.locator(report_selector)
        expect(form).to_have_attribute("action", "/projects/timeline/report")
        results = page.locator("#timeline-results")
        rows = results.locator("article")
        expect(rows.locator(".timeline-project strong")).to_have_text(["a", "b", "c", "a"])
        assert rows.locator("pre").all_text_contents() == [match_a, match_b, "c user=ana action=deploy", "a user=ana action=retry"]
        a, b = rows.nth(0), rows.nth(1)
        a_token, b_token = [row.locator(inputs).get_attribute("value") for row in [a, b]]
        expect(rows.nth(2).locator(inputs)).to_have_count(0)
        expect(results.locator(inputs)).to_have_count(3)
        a_id, b_id = [row.get_attribute("data-row-id") for row in [a, b]]
        a = rows.and_(page.locator(f'[data-row-id="{a_id}"]'))
        b = rows.and_(page.locator(f'[data-row-id="{b_id}"]'))
        a_check, b_check = a.locator(inputs), b.locator(inputs)
        b_check.check()
        a_check.check()
        context = a.locator("details .timeline-neighbors")
        lines = context.locator(".timeline-context-line")
        expect(lines.first).to_be_hidden()
        a.locator("summary").click()
        expect(lines.first).to_be_visible()
        expect(context.locator("th")).to_have_text(["Previous", "Next"])
        assert lines.all_text_contents() == ["a before <b>&", "a after\x00 café"]
        for width in [1280, 390]:
            page.set_viewport_size({"width": width, "height": 844 if width == 390 else 800})
            screenshot(page, "shared-report-selection", width)

        page.get_by_label("Value").fill("edited")
        assert dict(form.evaluate("form => [...new FormData(form)].filter(([key]) => key !== 'row')")) == {
            "start": "2026-01-02T00:00:00Z", "end": "", "key": "user", "value": "ana",
        }
        button = page.get_by_role("button", name="Download incident report")
        with page.expect_download() as event:
            button.click()
        assert event.value.suggested_filename == report_file.name
        event.value.save_as(report_file)

        page.get_by_role("button", name="Watch", exact=True).click()
        b_check.focus()
        expect(b_check).to_be_focused()
        changed = "a watch <neighbor>&\x00 café"
        ingest("a", 2, [changed])
        expect(lines.last).to_have_text(changed)
        assert lines.all_text_contents() == ["a before <b>&", changed]
        expect(lines.last).to_be_visible()
        expect(a_check).to_be_checked()
        expect(a_check).to_have_value(a_token)
        expect(b_check).to_be_checked()
        expect(b_check).to_have_value(b_token)
        expect(b_check).to_be_focused()
        assert form.evaluate("form => new FormData(form).getAll('row')") == [a_token, b_token]

        status = page.locator("#timeline-report-selection")
        altered = a_token[:-1] + ("1" if a_token.endswith("0") else "0")
        def change_token(route):
            response = route.fetch(timeout=5000)
            content = response.text().replace(f'value="{a_token}"', f'value="{altered}"', 1)
            route.fulfill(response=response, body=content)
        page.route(page.url, change_token)
        expect(a_check).to_have_value(altered)
        expect(results.locator(inputs + ":checked")).to_have_count(0)
        expect(b_check).to_be_focused()
        expect(status).to_contain_text("Select entries again")
        expect(button).to_be_disabled()
        page.unroute(page.url, change_token)
        expect(a_check).to_have_value(a_token)
        a_check.check()
        b_check.check()
        b_check.focus()
        expect(status).to_be_empty()
        ingest("c", 5, [f"c user=ana new={i}" for i in range(97)])
        expect(rows).to_have_count(100)
        expect(a).to_have_count(0)
        expect(context).to_have_count(0)
        expect(b_check).to_be_focused()
        expect(b_check).not_to_be_checked()
        expect(results.locator(inputs + ":checked")).to_have_count(0)
        expect(page.locator("#timeline-report-selection")).to_contain_text("Select entries again")
        expect(button).to_be_disabled()
        assert form.evaluate("""form => {
            let prevented = false;
            form.addEventListener('submit', event => { prevented = event.defaultPrevented; }, {once: true});
            form.requestSubmit();
            return prevented;
        }""")
        b_check.check()
        expect(button).to_be_enabled()
        expect(page.locator("#timeline-report-selection")).to_be_empty()
        page.get_by_role("button", name="Stop Watch").click()
        assert not errors, errors

def inspect_offline(browser):
    for width, height in [(1280, 800), (390, 844)]:
        with browser.new_context(offline=True, viewport={"width": width, "height": height}) as ctx:
            page = ctx.new_page()
            errors = monitor(page)
            requests = []
            page.on("request", lambda request: requests.append(request.url))
            page.goto(report_file.as_uri())
            articles = page.locator("article")
            expect(articles.locator(".timeline-project strong")).to_have_text(["a", "b"])
            expect(articles.locator("time")).to_have_text([stamp, stamp])
            assert articles.nth(0).locator("pre").all_text_contents() == ["a before <b>&", match_a, "a after\x00 café"]
            assert articles.nth(1).locator("pre").all_text_contents() == ["b before <b>&", match_b, "b after"]
            for field, value in {"class_uid": "3002", "user.name": "ana", "status_id": "1"}.items():
                field_label = articles.nth(1).locator("dt").get_by_text(field, exact=True)
                expect(field_label.locator("xpath=following-sibling::dd[1]")).to_have_text(value)
            expect(page.locator("a, link, img, iframe, pre *")).to_have_count(0)
            assert requests == [report_file.as_uri()], requests
            assert not errors, errors
            screenshot(page, "shared-incident-report", width)

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--no-sandbox", "--disable-dev-shm-usage"], timeout=10000)
    try:
        if stage == "download":
            download(browser)
        else:
            inspect_offline(browser)
    finally:
        browser.close()
`
