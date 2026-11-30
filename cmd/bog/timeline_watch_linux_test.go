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

	addr, client := startupTestAddress(t)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, privateDataDir(t), addr.String(), "", "-follow-file", app)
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
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("shipped timeline Watch: %v (context: %v)\n%s", err, browserCtx.Err(), out)
	}
	stopTimelineTestServer(t, p)
}

const shippedTimelineWatchDriver = `
import json
import sys

from playwright.sync_api import expect, sync_playwright

chromium, timeline, app = sys.argv[1:]
def ts(second):
    return f"2026-01-02T00:00:{second:02}Z"

raw05 = '192.0.2.5 - - [02/Jan/2026:00:00:05 +0000] "GET /orders?request_id=r-7 HTTP/1.1" 503 531'
raw01 = ts(1) + " INFO service=orders request_id=r-7 phase=queued"
raw02 = ts(2) + " WARN service=api request_id=r-70 phase=rejected"
raw03 = ts(3) + " INFO service=orders request_id=r-7 phase=retry"
raw06 = ts(6) + " INFO service=api request_id=r-7 phase=done"
fields05 = {"class_uid": "4002", "http_response.code": "503"}
rows_selector = "#timeline-results > article[data-row-id]"
inspect_snapshot = """root => Array.from(root.querySelectorAll(
    '#timeline-results > article[data-row-id]'), row => {
    return {
        id: row.dataset.rowId,
        timestamp: row.querySelector('time').dateTime,
        primary: row.querySelector('pre').textContent,
        rawRows: Array.from(row.querySelectorAll('.timeline-raw tr'), raw =>
            [raw.querySelector('th').textContent, raw.querySelector('pre').textContent]),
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
        page.on("request", lambda request: refreshes.append(request.url)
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

        def live_snapshot():
            return page.evaluate("() => (" + inspect_snapshot + ")(document)")

        def assert_matches(snapshot, *matches):
            assert [row["timestamp"] for row in snapshot] == [ts(second) for second, _ in matches], snapshot
            ids = {row["id"] for row in snapshot}
            assert "" not in ids and len(ids) == len(matches), snapshot
            for row, (_, raw) in zip(snapshot, matches):
                assert row["primary"] == raw, row
                assert [line for label, line in row["rawRows"] if label == "Match"] == [raw], row

        def active_filter():
            assert page.url == timeline, page.url
            expect(page.locator('[name="start"]')).to_have_value(ts(0))
            expect(page.locator('[name="end"]')).to_have_value("")
            expect(page.locator('[name="key"]')).to_have_value("request")
            expect(page.locator('[name="value"]')).to_have_value("r-7")

        navigation = page.goto(timeline)
        assert navigation.status == 200, navigation.status
        active_filter()
        expect_order(1)

        def is_refresh(response):
            return response.request.resource_type == "fetch" and response.url == timeline

        with page.expect_response(is_refresh) as initial:
            page.get_by_role("button", name="Watch", exact=True).click()
            expect(page.get_by_role("status")).to_have_text("Watching")
        assert initial.value.status == 200, initial.value.status
        expect_order(1)
        original = live_snapshot()
        assert_matches(original, (1, raw01))

        # Leave fetch and the polling timer intact. Observe the first refresh
        # after the ingest acknowledgement without holding or routing requests.
        committed = False
        with page.expect_response(lambda response: committed and is_refresh(response), timeout=8000) as pending:
            ingest((5, raw05), (2, raw02))
            committed = True
        response = pending.value
        assert response.url == timeline and response.status == 200, (response.url, response.status)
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
        preview = access.get_by_role("figure")
        expect(preview.get_by_text("Match", exact=True)).to_be_visible()
        expect(preview.locator("pre")).to_be_visible()
        assert preview.locator("pre").inner_text() == raw05
        access.locator("summary").click()
        expect(preview).to_be_hidden()
        match = access.get_by_role("row").filter(has=page.get_by_role("rowheader", name="Match", exact=True))
        expect(match.locator("pre")).to_be_visible()
        assert match.locator("pre").text_content() == raw05
        for field, value in fields05.items():
            detail = access.locator("dt").get_by_text(field, exact=True).locator("xpath=following-sibling::dd[1]")
            expect(detail).to_be_visible()
            expect(detail).to_have_text(value)
        expect(access.locator("details")).to_have_js_property("open", True)
        with open(app, "a", encoding="utf-8") as followed:
            written = followed.write(raw03 + "\n")
        assert written == len(raw03) + 1, written

        expect_order(1, 3, 5)
        before_stop = live_snapshot()
        assert_matches(before_stop, (1, raw01), (3, raw03), (5, raw05))
        assert [before_stop[0]["id"], before_stop[2]["id"]] == [row["id"] for row in wire], before_stop
        expect(access.locator("details")).to_have_js_property("open", True)
        previous = match.locator("xpath=preceding-sibling::tr[1]")
        expect(previous.get_by_role("rowheader")).to_have_text("Context")
        expect(previous.locator("pre")).to_have_text(raw03)
        row_at(3).evaluate("row => { window.lateRow = row; }")
        page.get_by_role("button", name="Stop Watch", exact=True).click()
        expect(page.get_by_role("status")).to_have_text("Stopped")
        stopped_at = len(refreshes)
        ingest((6, raw06))
        page.wait_for_timeout(5000)
        assert len(refreshes) == stopped_at, refreshes
        assert live_snapshot() == before_stop
        active_filter()

        page.get_by_role("button", name="Resume Watch", exact=True).click()
        expect_order(1, 3, 5, 6)
        resumed = live_snapshot()
        assert_matches(resumed, (1, raw01), (3, raw03), (5, raw05), (6, raw06))
        assert [row["id"] for row in resumed[:3]] == [row["id"] for row in before_stop], resumed
        assert row_at(3).evaluate("row => row === window.lateRow"), "unchanged row lost on resume"
        expect(access.locator("details")).to_have_js_property("open", True)
        expect(page.get_by_role("status")).to_have_text("Watching")
        active_filter()
        assert all(url == timeline for url in refreshes), refreshes
        assert not page_errors, page_errors
        page.close()
    finally:
        browser.close()
`
