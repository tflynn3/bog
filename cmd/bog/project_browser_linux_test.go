//go:build linux

package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestProjectInvestigationBrowser(t *testing.T) {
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

	binary := buildVolumeTestBinary(t)
	config := writeProjectFixture(t, `{
		"projects": ["a", "b"],
		"accounts": {
			"writer": {"password": "fixture-writer", "grants": {"a": ["send"], "b": ["send"]}},
			"reader": {"password": "fixture-reader", "grants": {"a": ["search"]}}
		}
	}`, 0600)
	addr, client := startupTestAddress(t)
	defer client.http.CloseIdleConnections()
	p := startChildWithReapTimeout(t, time.Second, binary, privateDataDir(t), addr.String(), "", "-project-config", config)
	startup, cancelStartup := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelStartup()
	req, err := http.NewRequestWithContext(startup, http.MethodGet, client.base+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	for {
		resp, err := client.http.Do(req)
		if err == nil {
			if body := serviceResponse(t, resp); resp.StatusCode != http.StatusOK || len(body) != 0 {
				t.Fatalf("healthz = %d %q", resp.StatusCode, body)
			}
			break
		}
		select {
		case err := <-p.done:
			p.reaped = true
			t.Fatalf("project startup: %v: %s", err, p.logs.String())
		case <-startup.Done():
			t.Fatal(errors.Join(startup.Err(), err))
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancelStartup()

	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", projectInvestigationBrowser, chromium, client.base)
	cmd.WaitDelay = time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("project investigation browser: %v (context: %v)\n%s", err, ctx.Err(), out)
	}
	t.Logf("Chromium observations:\n%s", out)
	stopTimelineTestServer(t, p)
}

const projectInvestigationBrowser = `
import base64
import http.client
import json
import sys
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

chromium, origin = sys.argv[1:]
project = "/projects/a"
start = "2026-01-02T00:00:00Z"
end = "2026-01-02T00:01:00Z"
def timestamp(second):
    return f"2026-01-02T00:00:{second:02}Z"

def ssh_line(project_id, ip):
    return f"Jan 2 00:00:01 edge-{project_id} sshd[41]: Accepted password for ana from 192.0.2.{ip} port 4022 ssh2"

ssh_a = ssh_line("a", 7)
ssh_b = ssh_line("b", 8)
a3 = "app=api user=ana id=A3"
writer_auth = "Basic " + base64.b64encode(b"writer:fixture-writer").decode()

def ingest(project_id, second, line):
    conn = http.client.HTTPConnection(urlsplit(origin).netloc, timeout=2)
    try:
        conn.request("POST", f"/projects/{project_id}/ingest",
                     json.dumps({"ts": timestamp(second), "line": line}) + "\n",
                     {"Authorization": writer_auth, "Content-Type": "application/x-ndjson"})
        response = conn.getresponse()
        body = response.read()
        assert response.status == 204 and body == b"", (project_id, response.status, body)
    finally:
        conn.close()

def scoped_get(path, status=200):
    return lambda response: (
        response.request.method == "GET" and urlsplit(response.url).path == project + path
        and (status is None or response.status == status)
    )

ingest("a", 1, ssh_a)
ingest("b", 1, ssh_b)

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--no-sandbox"], timeout=10000)
    try:
        context = browser.new_context(http_credentials={
            "username": "reader", "password": "fixture-reader", "origin": origin,
        })
        page = context.new_page()
        page.set_default_timeout(8000)
        page_errors = []
        page.on("pageerror", lambda error: page_errors.append(str(error)))

        assert page.goto(origin + "/").status == 200
        expect(page.get_by_role("link", name="a", exact=True)).to_have_attribute("href", project + "/")
        expect(page.get_by_role("link", name="b", exact=True)).to_have_count(0)
        page.get_by_role("link", name="a", exact=True).click()
        expect(page).to_have_url(origin + project + "/")

        page.locator("#start").fill(start)
        page.locator("#end").fill(end)
        page.locator("#contains").fill("sshd")
        with page.expect_response(scoped_get("/query", None)) as raw:
            page.get_by_role("button", name="Search", exact=True).click()
        assert raw.value.status == 200, raw.value.status
        expect(page.locator("#results td")).to_have_text([timestamp(1), ssh_a], timeout=8000)

        page.locator("#event-start").fill(start)
        page.locator("#event-end").fill(end)
        page.locator("#event-class").select_option("3002")
        page.locator("#event-user").fill("ana")
        with page.expect_response(scoped_get("/events", None)) as events:
            page.get_by_role("button", name="Search events").click()
        assert events.value.status == 200, events.value.status
        expect(page.locator("#event-results tr")).to_have_count(1, timeout=8000)
        page.get_by_role("button", name=f"Inspect event {timestamp(1)}").click()
        expect(page.locator("#event-fields dt").filter(has_text="Class UID").locator("+ dd")).to_have_text("3002")
        expect(page.locator("#event-raw-line")).to_have_text(ssh_a)

        tail = page.locator("#live-tail")
        rows = tail.locator("tbody tr")
        tail_requests, tail_responses, frames, failures, states = [], [], [], [], []
        network = context.new_cdp_session(page)
        network.send("Network.enable")
        def tail_request(event):
            if urlsplit(event["request"]["url"]).path.endswith("/tail"):
                tail_requests.append((event["requestId"], event["request"]["method"], event["request"]["url"]))
        def is_tail(event):
            return any(request[0] == event["requestId"] for request in tail_requests)
        network.on("Network.requestWillBeSent", tail_request)
        network.on("Network.responseReceived", lambda event: tail_responses.append(
            (event["response"]["status"], event["response"]["mimeType"])) if is_tail(event) else None)
        network.on("Network.eventSourceMessageReceived", lambda event: frames.append(
            (event["eventName"], event["data"])) if is_tail(event) else None)
        network.on("Network.loadingFailed", lambda event: failures.append(event["errorText"]) if is_tail(event) else None)
        try:
            tail.get_by_role("button", name="Live tail").click()
            expect(tail.get_by_role("status")).to_have_text("Live", timeout=8000)
            states.append(("Live", rows.count()))
            expect(page.locator("tbody tr")).to_have_count(0)
            expect(page.get_by_role("heading", name="Search history")).to_have_count(0)
            expect(page.get_by_role("heading", name="Event search")).to_have_count(0)
            assert len(tail_requests) == 1 and tail_requests[0][1:] == ("GET", origin + project + "/tail"), tail_requests
            assert tail_responses == [(200, "text/event-stream")], tail_responses
            assert frames == [("ready", "{}")], frames

            ingest("b", 2, "live-b")
            ingest("a", 2, "live-a")
            expect(rows.locator("td")).to_have_text([timestamp(2), "live-a"], timeout=8000)
            # Leave the stream open to check for any late or cross-project row.
            page.wait_for_timeout(1000)
            assert page.locator("tbody tr").count() == 1
            assert rows.locator("td").all_text_contents() == [timestamp(2), "live-a"]
            tail.get_by_role("button", name="Stop live tail").click()
            expect(tail.get_by_role("status")).to_have_text("Disconnected")
            expect(tail.get_by_role("button", name="Live tail")).to_be_visible()
            expect(page.locator("#results td")).to_have_text([timestamp(1), ssh_a])
            expect(page.locator("#event-results tr")).to_have_count(1)
            expect(page.locator("#event-raw-line")).to_have_text(ssh_a)
        finally:
            print(json.dumps({"tailRequests": tail_requests, "tailResponses": tail_responses,
                              "sseFrames": frames, "networkFailures": failures, "pageErrors": page_errors,
                              "states": states, "status": tail.get_by_role("status").all_text_contents(),
                              "rows": rows.locator("td").all_text_contents()}))

        page.get_by_role("link", name="Incident timeline").click()
        page.get_by_label("Start (UTC)").fill(start)
        expect(page.get_by_label("End (UTC)")).to_have_value("")
        page.get_by_label("Identifier").select_option("user")
        page.get_by_label("Value").fill("ana")
        with page.expect_response(scoped_get("/timeline", None)) as timeline:
            page.get_by_role("button", name="Search timeline").click()
        assert timeline.value.status == 200, timeline.value.status
        token = timeline.value.headers["bog-timeline-watch"]
        revision = int(timeline.value.headers["bog-timeline-revision"])
        assert token and revision == 0, (bool(token), revision)

        results = page.locator("#timeline-results")
        article = results.locator(":scope > article[data-row-id]")
        matches = article.locator(".timeline-raw-block:not(.timeline-context) pre")
        expect(matches).to_have_text([ssh_a], timeout=8000)
        with page.expect_response(scoped_get("/timeline/watch", None)) as first_watch:
            page.get_by_role("button", name="Watch", exact=True).click()
        assert first_watch.value.status in (202, 204), first_watch.value.status
        assert first_watch.value.request.header_value("bog-timeline-watch") == token
        expect(page.get_by_role("button", name="Stop Watch")).to_have_attribute("aria-pressed", "true")
        with page.expect_response(scoped_get("/timeline/watch")) as watch:
            ingest("a", 3, a3)
        assert watch.value.headers["bog-timeline-watch"] == token
        assert int(watch.value.headers["bog-timeline-revision"]) > revision
        expect(matches).to_have_text([ssh_a, a3], timeout=8000)
        expect(article.locator("time")).to_have_text([timestamp(1), timestamp(3)])
        assert ssh_b not in results.text_content()
        page.get_by_role("button", name="Stop Watch").click()
        expect(page.get_by_role("button", name="Resume Watch")).to_be_visible()
        assert not page_errors, page_errors
        print(json.dumps({"watchStatus": watch.value.status,
                          "watchRevision": watch.value.headers["bog-timeline-revision"],
                          "timelineMatches": matches.all_text_contents()}))
        context.close()
    finally:
        browser.close()
`
