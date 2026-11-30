//go:build linux

package main

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"bog/internal/store"
)

func TestShippedTimelineWatch(t *testing.T) {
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

	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	binary := filepath.Join(t.TempDir(), "bog")
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	first := store.Row{TS: start.Add(time.Second), Line: "2026-01-02T00:00:01Z INFO service=orders request_id=r-7 phase=queued"}
	app := filepath.Join(t.TempDir(), "app.log")
	if err := os.WriteFile(app, []byte(first.Line+"\n"), 0600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	addr, client := startupTestAddress(t)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, privateDataDir(t), addr.String(), "", "-follow-file", app, "-query-work-budget", "80000")
	client.waitReady(t, p)
	client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
	query := "/query?" + timelineTestBounds(start, start.Add(7*time.Second)).Encode()
	deadline := time.Now().Add(8 * time.Second)
	for {
		if rows := queryTimelineTestRows(t, client, query); slices.Equal(rows, []store.Row{first}) {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("waiting for followed row: /query returned %+v, want %+v", rows, first)
		}
		time.Sleep(20 * time.Millisecond)
	}

	filter := url.Values{"start": {start.Format(time.RFC3339)}, "key": {"request"}, "value": {"r-7"}}
	browserCtx, cancelBrowser := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancelBrowser()
	cmd := exec.CommandContext(browserCtx, python, "-c", shippedTimelineWatchDriver, chromium, client.base+"/timeline?"+filter.Encode(), app)
	cmd.WaitDelay = 2 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("shipped timeline Watch: %v (context: %v)\n%s", err, browserCtx.Err(), out)
	}
	t.Logf("Chromium Watch observations:\n%s", out)
	stopTimelineTestServer(t, p)
}

const shippedTimelineWatchDriver = `
import json
import sys
import time

from playwright.sync_api import expect, sync_playwright

chromium, timeline, app = sys.argv[1:]
def ts(second):
    return f"2026-01-02T00:00:{second:02}Z"

raw05 = '192.0.2.5 - - [02/Jan/2026:00:00:05 +0000] "GET /orders?request_id=r-7 HTTP/1.1" 503 531'
raw01 = ts(1) + " INFO service=orders request_id=r-7 phase=queued"
raw02 = ts(2) + " WARN service=api request_id=r-70 phase=rejected"
raw03 = ts(3) + " INFO service=orders request_id=r-7 phase=retry"
raw06 = ts(6) + " INFO service=api request_id=r-7 phase=done"
raw07 = ts(7) + " INFO service=api request_id=r-7 phase=acknowledged"
fields05 = {"class_uid": "4002", "http_response.code": "503"}
rows_selector = "#timeline-results > article[data-row-id]"
origin = timeline.split("/timeline?", 1)[0]
watch = timeline.replace("/timeline?", "/timeline/watch?", 1)
inspect_snapshot = """root => Array.from(root.querySelectorAll(
    '#timeline-results > article[data-row-id]'), row => {
    return {
        id: row.dataset.rowId,
        timestamp: row.querySelector('time').dateTime,
        times: row.querySelectorAll('time').length,
        rawCount: row.querySelectorAll('pre').length,
        rawRows: Array.from(row.querySelectorAll('.timeline-raw tr, .timeline-raw-block'), raw =>
            [raw.querySelector('th, .timeline-raw-label').textContent, raw.querySelector('pre').textContent]),
        fields: Object.fromEntries(Array.from(row.querySelectorAll('dt'),
            field => [field.textContent, field.nextElementSibling.textContent]))
    };
})"""

with sync_playwright() as playwright:
    browser = playwright.chromium.launch(executable_path=chromium, args=["--disable-dev-shm-usage"])
    try:
        page = browser.new_page()
        page.set_default_timeout(5000)
        page_errors = []
        page.on("pageerror", lambda error: page_errors.append(str(error)))
        refreshes = []
        page.on("request", lambda request: refreshes.append(request)
                if request.resource_type == "fetch" else None)

        def ingest(*rows):
            body = "".join(json.dumps({"ts": ts(second), "line": line}) + "\n" for second, line in rows)
            response = page.request.post(timeline.split("/timeline?", 1)[0] + "/ingest",
                                         data=body, headers={"Content-Type": "application/x-ndjson"},
                                         timeout=5000)
            assert response.status == 204, (response.status, response.text())

        def expect_order(*seconds):
            expect(page.locator(rows_selector + " time")).to_have_text(
                [ts(second) for second in seconds], timeout=8000)

        def row_at(second):
            return page.locator(rows_selector).filter(has=page.locator(f'time[datetime="{ts(second)}"]'))

        def match_at(second):
            return row_at(second).locator(".timeline-raw-block:not(.timeline-context)")

        def live_snapshot():
            return page.evaluate("() => (" + inspect_snapshot + ")(document)")

        def assert_matches(snapshot, *matches):
            assert [row["timestamp"] for row in snapshot] == [ts(second) for second, _ in matches], snapshot
            ids = {row["id"] for row in snapshot}
            assert "" not in ids and len(ids) == len(matches), snapshot
            for row, (_, raw) in zip(snapshot, matches):
                assert row["times"] == 1 and row["rawCount"] == len(row["rawRows"]), row
                assert [line for label, line in row["rawRows"] if label == "Match"] == [raw], row

        def active_filter():
            assert page.url == timeline, page.url
            assert page.evaluate("window.timelineDocument === document"), "timeline navigated"
            expect(page.locator('[name="start"]')).to_have_value(ts(0))
            expect(page.locator('[name="end"]')).to_have_value("")
            expect(page.locator('[name="key"]')).to_have_value("request")
            expect(page.locator('[name="value"]')).to_have_value("r-7")

        navigation = page.goto(timeline)
        assert navigation.status == 200, navigation.status
        page.evaluate("() => { window.timelineDocument = document; }")
        active_filter()
        expect_order(1)
        original = live_snapshot()
        assert_matches(original, (1, raw01))
        expect(page.locator("#timeline-results article, #timeline-results tr")).to_have_count(1)
        expect(match_at(1).locator("pre")).to_be_visible()

        def is_refresh(response):
            return response.request.method == "GET" and response.request.resource_type == "fetch" and response.url == watch

        with page.expect_response(is_refresh) as initial:
            page.get_by_role("button", name="Watch", exact=True).click()
            expect(page.get_by_role("status")).to_have_text("Watching")
        assert initial.value.status == 204, initial.value.status
        assert initial.value.request.headers["bog-timeline-watch"] == navigation.headers["bog-timeline-watch"]
        expect_order(1)
        assert live_snapshot() == original

        responses = []
        page.on("response", lambda response: responses.append(response) if is_refresh(response) else None)
        ingest((5, raw05), (2, raw02))
        committed_requests = len(refreshes)
        expect_order(1, 5)
        post_ingest = next((response for response in responses
                            if response.request in refreshes[committed_requests:]), None)
        if post_ingest is None:
            post_ingest = page.wait_for_event("response", predicate=lambda response: is_refresh(response)
                                               and response.request in refreshes[committed_requests:])
        response = next(response for response in responses if response.status == 200)
        print(f"First post-ingest refresh: HTTP {post_ingest.status}; snapshot: HTTP {response.status}", flush=True)
        assert response.url == watch and response.status == 200, (response.url, response.status)
        assert response.headers["content-type"] == "text/html; charset=utf-8", response.headers
        wire = page.evaluate("(html) => (" + inspect_snapshot +
                             ")(new DOMParser().parseFromString(html, 'text/html'))", response.text())
        assert_matches(wire, (1, raw01), (5, raw05))
        assert wire[0]["id"] == original[0]["id"], wire
        assert wire[1]["rawRows"] == [["Context", raw02], ["Match", raw05]], wire[1]
        assert {field: wire[1]["fields"].get(field) for field in fields05} == fields05, wire[1]
        expect(page.get_by_role("status")).to_have_text("Watching")
        expect_order(1, 5)
        live = live_snapshot()
        assert live == wire, (live, wire)
        active_filter()

        access = row_at(5)
        match = match_at(5)
        expect(match.locator("pre")).to_be_visible()
        assert match.locator("pre").text_content() == raw05
        expect(access.locator(".timeline-context")).to_be_hidden()

        def expect_access_fields():
            for field, value in fields05.items():
                detail = access.locator("dt").get_by_text(field, exact=True).locator("xpath=following-sibling::dd[1]")
                expect(detail).to_be_visible()
                expect(detail).to_have_text(value)

        expect_access_fields()
        print(f"T05 before expansion: Match visible={match.locator('pre').is_visible()}, "
              f"OCSF visible={access.locator('dl').is_visible()}", flush=True)
        match.evaluate("row => { window.accessMatch = row; }")
        access.locator("summary").click()
        expect(match.locator("pre")).to_be_visible()
        assert match.evaluate("row => row === window.accessMatch"), "opening details replaced the Match"
        assert match.locator("pre").text_content() == raw05
        expect(access.locator(".timeline-context")).to_be_visible()
        expect_access_fields()
        expect(access.locator("details")).to_have_js_property("open", True)
        print(f"T05 after expansion: Match visible={match.locator('pre').is_visible()}, "
              f"OCSF visible={access.locator('dl').is_visible()}", flush=True)
        with open(app, "a", encoding="utf-8") as followed:
            written = followed.write(raw03 + "\n")
        assert written == len(raw03) + 1, written

        expect_order(1, 3, 5)
        before_stop = live_snapshot()
        assert_matches(before_stop, (1, raw01), (3, raw03), (5, raw05))
        expect(match_at(3).locator("pre")).to_be_visible()
        assert [before_stop[0]["id"], before_stop[2]["id"]] == [row["id"] for row in wire], before_stop
        expect(access.locator("details")).to_have_js_property("open", True)
        assert match.evaluate("row => row === window.accessMatch"), "context repair replaced the Match"
        previous = match.locator("xpath=preceding-sibling::*[1]")
        expect(previous.locator(".timeline-raw-label")).to_have_text("Context")
        expect(previous.locator("pre")).to_have_text(raw03)
        row_at(3).evaluate("row => { window.lateRow = row; }")
        page.get_by_role("button", name="Stop Watch", exact=True).click()
        expect(page.get_by_role("status")).to_have_text("Stopped")
        stopped_at = len(refreshes)
        paused_at = time.monotonic()
        ingest((6, raw06))
        # More relevant bytes than a fresh search can scan under the configured
        # budget. Publish the entire paused burst into history before resuming.
        for first in range(0, 3000, 600):
            ingest(*((0, f"request_id=r-70 pad={'x' * 240} seq={i}") for i in range(first, first + 600)))
        state = origin + "/_capacity/compaction?cutoff=3005&action="
        started = page.request.post(state + "start", timeout=5000)
        assert started.ok, (started.status, started.text())
        deadline = time.monotonic() + 8
        while True:
            status = page.request.get(state + "status", timeout=5000)
            assert status.ok, (status.status, status.text())
            if status.json()["state"] == "complete":
                break
            assert time.monotonic() < deadline, status.text()
            page.wait_for_timeout(20)
        remaining = max(0, 5000 - int((time.monotonic() - paused_at) * 1000))
        page.wait_for_timeout(remaining)
        assert len(refreshes) == stopped_at, [request.url for request in refreshes]
        assert live_snapshot() == before_stop
        active_filter()

        assert page.request.get(timeline, timeout=5000).status == 503
        partial = []
        page.on("response", lambda response: partial.append(response) if is_refresh(response)
                and response.status == 202 else None)
        page.get_by_role("button", name="Resume Watch", exact=True).click()
        expect_order(1, 3, 5, 6)
        assert len(partial) > 3, "burst did not use bounded continuations"
        resumed = live_snapshot()
        assert_matches(resumed, (1, raw01), (3, raw03), (5, raw05), (6, raw06))
        assert [row["id"] for row in resumed[:3]] == [row["id"] for row in before_stop], resumed
        assert row_at(3).evaluate("row => row === window.lateRow"), "unchanged row lost on resume"
        expect(access.locator("details")).to_have_js_property("open", True)
        expect(match_at(6).locator("pre")).to_be_visible()
        expect(page.get_by_role("status")).to_have_text("Watching")
        active_filter()

        # Retire the issuing session while stopped to force the same 410 a
        # browser receives after idle expiry. One-shot navigation still fails.
        page.get_by_role("button", name="Stop Watch", exact=True).click()
        token = navigation.headers["bog-timeline-watch"]
        retired = page.request.delete(watch, headers={"Bog-Timeline-Watch": token}, timeout=5000)
        assert retired.status == 204, (retired.status, retired.text())
        ingest((7, raw07))
        refusal = page.request.get(timeline, timeout=5000)
        assert refusal.status == 503 and refusal.text() == "query work budget exhausted\n", (refusal.status, refusal.text())
        assert live_snapshot() == resumed
        page.evaluate("""selector => {
            window.recoveryStates = [];
            const observer = new MutationObserver(() => window.recoveryStates.push(
                Array.from(document.querySelectorAll(selector), row => [row.dataset.rowId, row.querySelector('details').open])));
            observer.observe(document.querySelector('#timeline-results'), {childList: true, subtree: true, attributes: true});
        }""", rows_selector)
        recovery_start = len(responses)
        with page.expect_response(lambda response: is_refresh(response) and response.status == 410) as expired:
            page.get_by_role("button", name="Resume Watch", exact=True).click()
        assert expired.value.request.headers["bog-timeline-watch"] == token
        expect_order(1, 3, 5, 6, 7)
        recovered = live_snapshot()
        assert_matches(recovered, (1, raw01), (3, raw03), (5, raw05), (6, raw06), (7, raw07))
        recovery = responses[recovery_start:]
        assert [response.status for response in recovery[:2]] == [410, 202], [response.status for response in recovery]
        opening = recovery[1]
        replacement = opening.headers["bog-timeline-watch"]
        assert "bog-timeline-watch" not in opening.request.headers and replacement != token
        progress = [response for response in recovery[2:] if response.status == 202]
        assert len(progress) > 3 and all(response.request.headers["bog-timeline-watch"] == replacement
                                         and response.headers["bog-timeline-revision"] == "0" for response in progress)
        states = page.evaluate("window.recoveryStates")
        assert states == [[[row["id"], row["timestamp"] == ts(5)] for row in recovered]], states
        assert [row["id"] for row in recovered[:4]] == [row["id"] for row in resumed], recovered
        assert row_at(3).evaluate("row => row === window.lateRow"), "unchanged row lost during recovery"
        assert match.evaluate("row => row === window.accessMatch"), "Match remounted during recovery"
        expect(access.locator("details")).to_have_js_property("open", True)
        expect_access_fields()
        active_filter()
        assert all(request.url == watch for request in refreshes), [request.url for request in refreshes]
        assert not page_errors, page_errors
        page.close()
    finally:
        browser.close()
`
