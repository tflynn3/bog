//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

const patternEvidenceFixture = `{"projects":["edge","api","hidden"],"accounts":{
	"writer":{"password":"writer","grants":{"edge":["send"],"api":["send"],"hidden":["send"]}},
	"reader":{"password":"reader","grants":{"edge":["search"],"api":["search"]}},
	"auditor":{"password":"auditor","grants":{"edge":["search"],"api":["search"],"hidden":["search"]}}
}}`

func TestSharedTimelinePatternChangeEvidence(t *testing.T) {
	client, process := startSharedTimelineFixtureServer(t, patternEvidenceFixture)
	t.Cleanup(func() { stopTimelineTestServer(t, process) })
	checkout := func(second int, ip, path string, code int) store.Row {
		return projectDownloadRow(second, fmt.Sprintf(`%s - - [02/Jan/2026:00:01:00 +0000] "GET %s HTTP/1.1" %d 128`, ip, path, code))
	}
	const edgePath, apiPath = "/checkout/order%2Fedge", "/checkout/api-first"
	edge := checkout(62, "192.0.2.20", edgePath+"?q=<script>&ref=café", 502)
	api := checkout(64, "192.0.2.40", apiPath, 504)
	queue := projectDownloadRow(66, "\nqueue stalled job=café\x00\r\n")
	hiddenQueue := projectDownloadRow(60, "queue stalled job=private")
	ingestSharedTimelineRows(t, client, "edge", checkout(81, "192.0.2.21", "/checkout/edge-late", 503), edge,
		checkout(62, "192.0.2.22", "/checkout/edge-tie", 200))
	ingestSharedTimelineRows(t, client, "api", checkout(84, "192.0.2.41", "/checkout/api-late", 503), api,
		checkout(64, "192.0.2.42", "/checkout/api-tie", 200),
		projectDownloadRow(98, "queue stalled job=late"), queue,
		projectDownloadRow(66, "queue stalled job=tie"), projectDownloadRow(70, "queue stalled job=another"),
		projectDownloadRow(73, "queue stalled job=another"))
	var privateRows []store.Row
	for i := range 5 {
		privateRows = append(privateRows, checkout(30+i, "192.0.2.60", fmt.Sprintf("/checkout/private-%d", i), 200))
	}
	ingestSharedTimelineRows(t, client, "hidden", append(privateRows, hiddenQueue)...)

	for _, tc := range []struct {
		account string
		status  int
	}{{"writer", http.StatusForbidden}, {"", http.StatusUnauthorized}} {
		sharedTimelineResponse(t, client, http.MethodGet, sharedChangesQuery, tc.account, "", tc.status)
	}
	for _, tc := range []struct {
		account     string
		wantResults int
		forbidden   []string
	}{
		{"reader", 2, []string{`data-project="hidden"`, "job=private", "<script>&ref=", "edge-tie", "api-tie", "edge-late", "api-late"}},
		{"auditor", 1, []string{"/checkout/", "private-"}},
	} {
		body := sharedTimelineResponse(t, client, http.MethodGet, sharedChangesQuery, tc.account, "", http.StatusOK)
		if got := len(sharedChangesArticles.FindAllStringSubmatch(body, -1)); got != tc.wantResults {
			t.Fatalf("%s got %d findings, want %d", tc.account, got, tc.wantResults)
		}
		for _, deny := range tc.forbidden {
			if strings.Contains(body, deny) {
				t.Errorf("%s received %q", tc.account, deny)
			}
		}
	}

	t.Run("browser", func(t *testing.T) {
		python := os.Getenv("BOG_TEST_PLAYWRIGHT_PYTHON")
		if python == "" {
			var err error
			python, err = exec.LookPath("/opt/bog-playwright/bin/python3")
			if err != nil {
				t.Skip("Playwright unavailable")
			}
		}
		chromium := os.Getenv("BOG_TEST_CHROMIUM")
		if chromium == "" {
			var err error
			chromium, err = exec.LookPath("chromium")
			if err != nil {
				t.Skip("Chromium unavailable")
			}
		}
		want, err := json.Marshal(map[string]string{
			"edge": edge.Line, "edgePath": edgePath, "api": api.Line, "apiPath": apiPath,
			"queue": queue.Line, "hiddenQueue": hiddenQueue.Line,
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, python, "-u", "-c", patternChangeEvidenceBrowser, chromium, client.base+sharedChangesQuery, string(want))
		cmd.WaitDelay = time.Second
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("pattern evidence browser: %v (context %v)\n%s", err, ctx.Err(), out)
		}
	})
}

const patternChangeEvidenceBrowser = `
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

chromium, url, want = sys.argv[1:]
want = json.loads(want)
origin = urlsplit(url)

def examples(finding, baseline, incident, projects):
    expect(finding).to_have_attribute("data-kind", "New")
    expect(finding.locator(".pattern-change-totals dd")).to_have_text([baseline, incident])
    expect(finding.get_by_role("rowheader")).to_have_text(projects)
    details = finding.locator("details")
    assert not details.evaluate("(node) => node.open")
    details.locator("summary").click()
    assert details.evaluate("(node) => node.open")
    rows = details.locator(".pattern-change-example")
    assert rows.evaluate_all("(rows) => rows.map((row) => row.dataset.project)") == projects
    return rows

def line(row, expected):
    raw = row.locator("pre")
    expect(raw).to_be_visible()
    assert raw.text_content() == expected, repr(raw.text_content())
    expect(raw.locator("*")).to_have_count(0)

def ocsf(row, path, address, code):
    fields = dict(zip(row.locator("dt").all_text_contents(), row.locator("dd").all_text_contents(), strict=True))
    assert fields == {
        "class_uid": "4002", "src_endpoint.ip": address,
        "http_request.http_method": "GET", "http_request.url.path": path, "http_response.code": code,
    }, fields

def no_projection(row):
    expect(row.get_by_text("No OCSF projection", exact=True)).to_be_visible()
    expect(row.locator("dl")).to_have_count(0)

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--no-sandbox"], timeout=10000)
    try:
        for account, width, height in [("reader", 1280, 800), ("reader", 390, 844), ("auditor", 1280, 800)]:
            ctx = browser.new_context(viewport={"width": width, "height": height},
                                      http_credentials={"username": account, "password": account,
                                                        "origin": f"{origin.scheme}://{origin.netloc}"})
            page = ctx.new_page()
            page.set_default_timeout(8000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
            assert page.goto(url).status == 200
            findings = page.locator(".pattern-change")
            checkout = findings.filter(has=page.locator("code", has_text="/checkout/"))
            queues = findings.filter(has=page.locator("code", has_text="queue stalled"))
            if account == "reader":
                expect(findings).to_have_count(2)
                rows = examples(checkout, "0", "6", ["edge", "api"])
                expect(checkout.locator("table time")).to_have_text(["2026-01-02T00:01:02Z", "2026-01-02T00:01:04Z"])
                line(rows.nth(0), want["edge"])
                line(rows.nth(1), want["api"])
                ocsf(rows.nth(0), want["edgePath"], "192.0.2.20", "502")
                ocsf(rows.nth(1), want["apiPath"], "192.0.2.40", "504")
                rows = examples(queues, "0", "5", ["api"])
            else:
                expect(findings).to_have_count(1)
                expect(checkout).to_have_count(0)
                rows = examples(queues, "0", "6", ["hidden", "api"])
                expect(queues.locator("table time")).to_have_text(["2026-01-02T00:01:00Z", "2026-01-02T00:01:06Z"])
                line(rows.first, want["hiddenQueue"])
                no_projection(rows.first)
            line(rows.last, want["queue"])
            no_projection(rows.last)
            assert page.evaluate("document.documentElement.scrollWidth") == width
            assert not errors, (width, errors)
            if account == "reader" and os.environ.get("BOG_UI_ARTIFACTS_DIR"):
                out_dir = Path(os.environ["BOG_UI_ARTIFACTS_DIR"])
                if out_dir.is_dir():
                    page.screenshot(path=str(out_dir / f"pattern-change-evidence-{width}.png"), full_page=True)
            ctx.close()
    finally:
        browser.close()
`

type patternProjectionBudget struct {
	limit, used uint64
}

func (b *patternProjectionBudget) ReserveQueryBytes(n uint64) error {
	if n > b.limit-b.used {
		return httpapi.ErrQueryScanCapacityExhausted
	}
	b.used += n
	return nil
}

func (b *patternProjectionBudget) ReleaseQueryBytes(n uint64) { b.used -= n }

func TestPairedTimelinePatternEvidenceUsesOriginProjector(t *testing.T) {
	member := func(name string, count uint64) *retainedView {
		t.Helper()
		projector, err := ingest.CompileEventMappings([]byte(fmt.Sprintf(`{"mappings":[{"class_uid":3002,
		    "pattern":"^queue stalled job=selected$","fields":{"user.name":%q,"status_id":1}}]}`, name)))
		if err != nil {
			t.Fatal(err)
		}
		return &retainedView{
			recoveryView: recoveryView{point: checkpoint.RecoveryPoint{CommittedOrdinal: count}},
			projector:    projector,
		}
	}
	active := member("additional", 2)
	active.original, active.offset = member("original", 5), 5
	capture := timelineWatchCapture{view: active}
	for _, tc := range []struct {
		ordinal uint64
		user    string
	}{{4, "original"}, {5, "additional"}} {
		row := httpapi.TimelineWatchRow{Position: httpapi.TimelineWatchPosition{Ordinal: tc.ordinal}, Line: "queue stalled job=selected"}
		for _, budget := range []uint64{0, 1 << 20} {
			memory := &patternProjectionBudget{limit: budget}
			called := false
			work := store.NewQueryWork(t.Context(), 1<<20)
			err := capture.ProjectPatternChangeRow(row, work, memory, func(event ingest.OCSFEvent) error {
				called = true
				if event.ClassUID != ingest.Authentication || event.User != tc.user || memory.used == 0 {
					t.Errorf("ordinal %d: event %+v, reserved %d bytes", tc.ordinal, event, memory.used)
				}
				return nil
			})
			if (budget == 0 && (!errors.Is(err, httpapi.ErrQueryScanCapacityExhausted) || called)) ||
				(budget != 0 && (err != nil || !called)) || memory.used != 0 {
				t.Fatalf("ordinal %d with %d bytes: called %t, held %d, error %v", tc.ordinal, budget, called, memory.used, err)
			}
		}
	}
}
