//go:build linux

package main

import (
	"context"
	"fmt"
	"html"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

const sharedCountPath = "/projects/timeline/counts"
const sharedCountQuery = "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:04:00Z&step=60&class_uid=4002"
const sharedCountFixture = `{"projects":["api","web","private"],"accounts":{
	"writer":{"password":"writer","grants":{"api":["send"],"web":["send"],"private":["send"]}},
	"reader":{"password":"reader","grants":{"api":["search"],"web":["search"]}}
}}`

var (
	countSeries = regexp.MustCompile(`(?s)<tr data-series="([^"]+)">(.*?)</tr>`)
	countCell   = regexp.MustCompile(`<td data-count="([0-9]+)">([0-9]+)</td>`)
)

func assertCountTable(t *testing.T, body string, want map[string][]int) {
	t.Helper()
	got := make(map[string][]int)
	for _, row := range countSeries.FindAllStringSubmatch(body, -1) {
		label := html.UnescapeString(row[1])
		if _, exists := got[label]; exists {
			t.Fatalf("duplicate series %q", label)
		}
		for _, cell := range countCell.FindAllStringSubmatch(row[2], -1) {
			n, err := strconv.Atoi(cell[1])
			if err != nil || cell[1] != cell[2] {
				t.Fatalf("invalid count cell %q", cell)
			}
			got[label] = append(got[label], n)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("count table = %v, want %v", got, want)
	}
}

func seedSharedCountBrowser(t *testing.T, client serviceClient) {
	t.Helper()
	row := func(second, code int, path string) store.Row {
		return projectDownloadRow(second, fmt.Sprintf(`192.0.2.9 - - [02/Jan/2026:00:00:00 +0000] "GET %s HTTP/1.1" %d 12`, path, code))
	}
	duplicate := row(60, 503, "/v1/items")
	ingestSharedTimelineRows(t, client, "api", row(-1, 503, "/v1/items"), row(0, 200, "/<café>&"),
		duplicate, duplicate, projectDownloadRow(90, "cache refreshed"), row(180, 503, "/v1/items"))
	ingestSharedTimelineRows(t, client, "web", row(59, 503, "/v1/items"), row(60, 200, "/v1/items"))
	ingestSharedTimelineRows(t, client, "private", row(60, 418, "/private"))
}

func TestSharedProjectTimelineCountsListener(t *testing.T) {
	client, p := startSharedTimelineFixtureServer(t, sharedCountFixture)
	seedSharedCountBrowser(t, client)
	query := strings.Replace(sharedCountQuery, "00:04:00", "00:03:00", 1)
	count := func(group string) string {
		return sharedTimelineResponse(t, client, http.MethodGet, sharedCountPath+query+"&group="+group, "reader", "", 200)
	}
	assertCountTable(t, count("project"), map[string][]int{"api": {1, 2, 0}, "web": {1, 1, 0}})
	assertCountTable(t, count("http_response.code"), map[string][]int{"200": {1, 1, 0}, "503": {1, 2, 0}})
	bad := sharedCountPath + strings.Replace(query, "step=60", "step=0", 1) + "&group=project"
	sharedTimelineResponse(t, client, http.MethodGet, bad, "reader", "", 400)
	sharedTimelineResponse(t, client, http.MethodGet, bad, "", "", 401)
	sharedTimelineResponse(t, client, http.MethodGet, bad, "writer", "", 403)
	sharedTimelineResponse(t, client, http.MethodPost, bad, "reader", "", 405)
	sharedTimelineResponse(t, client, http.MethodPatch, "/projects/api/query", "reader", "", 405)
	p.stop(t)
}

func TestSharedProjectTimelineCountsMappedAcrossVolumes(t *testing.T) {
	binary, original, additional := buildVolumeTestBinary(t), privateDataDir(t), privateDataDir(t)
	rules := filepath.Join(t.TempDir(), "auth.json")
	const mapping = `{"mappings":[{"class_uid":3002,"pattern":"^auth user=(?P<u>[^ ]+) result=(?P<s>[12]) ","fields":{"user.name":"${u}","status_id":"${s}"}}]}`
	if err := os.WriteFile(rules, []byte(mapping), 0600); err != nil {
		t.Fatal(err)
	}
	config := writeProjectFixture(t, fmt.Sprintf(`{"projects":["a","b"],%s,"project_options":{"a":{"ocsf_mappings":%q},"b":{"ocsf_mappings":%q}}}`,
		recoveryAccounts, rules, rules), 0600)
	p, client := startRecoveryServer(t, binary, original, "", config, "")
	row := projectDownloadRow(60, "auth user=<café>& result=2 trace=dup ")
	requireRecoveryResponse(t, client, "POST", "/projects/a/ingest", "sender", volumePayload(t, row), 204)
	stopRecoveryServer(t, p)
	p, client = startRecoveryServer(t, binary, original, additional, config, "")
	requireRecoveryResponse(t, client, "POST", "/projects/a/ingest", "sender", volumePayload(t, row), 204)
	requireRecoveryResponse(t, client, "POST", "/projects/b/ingest", "sender",
		volumePayload(t, projectDownloadRow(1, "auth user=ok result=1 trace=new ")), 204)
	query := sharedCountPath + strings.Replace(sharedCountQuery, "class_uid=4002", "class_uid=3002", 1)
	res := requireRecoveryResponse(t, client, "GET", query+"&group=status_id", "ana", "", 200)
	assertCountTable(t, res.body, map[string][]int{"1": {1, 0, 0, 0}, "2": {0, 2, 0, 0}})
	res = requireRecoveryResponse(t, client, "GET", query+"&group=user.name&status_id=2", "ana", "", 200)
	assertCountTable(t, res.body, map[string][]int{"<café>&": {0, 2, 0, 0}})
	stopRecoveryServer(t, p)
}

func TestSharedProjectTimelineCountsRestartFixture(t *testing.T) {
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	const fixture = `{"projects":["api","web"],"accounts":{
		"writer":{"password":"writer","grants":{"api":["send"],"web":["send"]}},
		"reader":{"password":"reader","grants":{"api":["search"],"web":["search"]}}
	}}`
	config := writeProjectFixture(t, fixture, 0600)
	address, client := startupTestAddress(t)
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func(extra ...string) *child {
		t.Helper()
		flags := append([]string{"-project-config", config}, extra...)
		p := startChild(t, binary, dir, address.String(), "", flags...)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, address.Port)
		return p
	}
	ingest := func(start, end int) {
		t.Helper()
		for _, id := range []string{"api", "web"} {
			for first := start; first < end; first += 500 {
				rows := make([]store.Row, 500)
				for i := range rows {
					rows[i] = countRestartFixtureRow(id, first+i)
				}
				ingestSharedTimelineRows(t, client, id, rows...)
			}
		}
	}
	count := func(group, extra string, status int) string {
		t.Helper()
		start := time.Now()
		body := sharedTimelineResponse(t, client, http.MethodGet, sharedCountPath+sharedCountQuery+"&group="+group+extra, "reader", "", status)
		elapsed := time.Since(start)
		if elapsed > 5*time.Second {
			t.Fatalf("group %s returned in %v, want at most 5s", group, elapsed)
		}
		t.Logf("group %s, status %d in %v", group, status, elapsed)
		return body
	}

	p := start("-query-work-budget=1")
	ingest(0, 13500)
	const filter = "&http_response.code=503"
	if body := count("project", filter, 503); body != "query work budget exhausted\n" {
		t.Fatalf("work refusal: %q", body)
	}
	checkCheckpointProcessMemory(t, p)
	p.stop(t)

	p = start()
	ingest(13500, 18000)
	assertCountTable(t, count("project", filter, 200), map[string][]int{"api": {0, 1500, 0, 0}, "web": {0, 0, 0, 1500}})
	assertCountTable(t, count("http_response.code", "", 200), map[string][]int{"200": {3000, 1500, 3000, 1500}, "503": {0, 1500, 0, 1500}})
	checkCheckpointProcessMemory(t, p)
	p.stop(t)
}

func countRestartFixtureRow(project string, i int) store.Row {
	bucket := i / 4500
	ts := projectDownloadRow(60*bucket, "").TS.Add(time.Duration(i%4500) * 13 * time.Millisecond)
	stamp, ip := ts.Format("15:04:05"), fmt.Sprintf("2001:db8::%x", i+1)
	var line string
	switch i % 3 {
	case 0:
		method, code := "GET", 200
		if i%2 != 0 {
			method = "POST"
		}
		if project == "api" && bucket == 1 || project == "web" && bucket == 3 {
			code = 503
		}
		line = fmt.Sprintf(`%s - - [02/Jan/2026:%s +0000] "%s /v%d/items/%d?trace=%s-%d HTTP/1.1" %d %d`,
			ip, stamp, method, i%4, i, project, i, code, 200+i%8192)
	case 1:
		line = fmt.Sprintf("Jan 2 %s edge sshd[%d]: Failed password for u%d from %s port %d ssh2", stamp, i+1, i, ip, 20000+i)
	case 2:
		line = fmt.Sprintf("job=%d worker=%d elapsed_ms=%d peer=%s retrying", i, i%31, i%277, ip)
	}
	return store.Row{TS: ts, Line: line}
}

func TestSharedProjectTimelineCountsBrowser(t *testing.T) {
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
	client, p := startSharedTimelineFixtureServer(t, sharedCountFixture)
	seedSharedCountBrowser(t, client)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", sharedCountBrowser, chromium, client.base)
	cmd.WaitDelay = time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("counts browser: %v (context: %v)\n%s", err, ctx.Err(), out)
	} else {
		t.Logf("%s", out)
	}
	p.stop(t)
}

const sharedCountBrowser = `
import os
from pathlib import Path
import sys
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

chromium, origin = sys.argv[1:]
artifacts = os.environ.get("BOG_UI_ARTIFACTS_DIR")

with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--no-sandbox"], timeout=10000)
    for name, width, height in [("desktop", 1280, 800), ("mobile", 390, 844)]:
        with browser.new_context(viewport={"width": width, "height": height},
                http_credentials={"username": "reader", "password": "reader", "origin": origin}) as ctx:
            page = ctx.new_page()
            page.set_default_timeout(8000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)

            assert page.goto(origin + "/").status == 200
            page.get_by_role("link", name="Incident timeline").click()
            page.get_by_role("link", name="Event counts").click()
            expect(page.get_by_role("heading", name="Event counts")).to_be_visible()

            page.get_by_label("Start (RFC3339)").fill("2026-01-02T00:00:00Z")
            page.get_by_label("End (RFC3339)").fill("2026-01-02T00:03:00Z")
            group = page.get_by_label("Group by")
            table = page.get_by_role("table")
            submit = page.get_by_role("button", name="Count events")
            submit.click()
            expect(table.locator("tbody th")).to_have_text(["api", "web"])
            expect(table.locator("tbody tr").nth(0).locator("td")).to_have_text(["1", "2", "0"])
            expect(table.locator("tbody tr").nth(1).locator("td")).to_have_text(["1", "1", "0"])
            assert page.evaluate("document.documentElement.scrollWidth") == width
            if name == "mobile":
                scroll = page.get_by_role("region", name="Event count table")
                label = table.locator("tbody th").first
                left = label.bounding_box()["x"]
                assert scroll.evaluate("(el) => { el.scrollLeft = el.scrollWidth; return el.scrollLeft; }") > 0
                assert label.bounding_box()["x"] == left
                scroll.evaluate("(el) => { el.scrollLeft = 0; }")
            if artifacts:
                page.screenshot(path=Path(artifacts) / f"event-counts-{name}.png", full_page=True)

            group.select_option("http_request.url.path")
            submit.click()
            expect(table.locator("tbody th")).to_have_text(["/<café>&", "/v1/items"])
            expect(table.locator("tbody th").first.locator("*")).to_have_count(0)

            group.select_option("http_request.http_method")
            submit.click()
            expect(table.locator("tbody th")).to_have_text(["GET"])
            expect(table.locator("td")).to_have_text(["2", "3", "0"])

            page.get_by_text("Exact filters").click()
            page.locator("input[name='http_response.code']").fill("503")
            group.select_option("http_response.code")
            submit.click()
            assert parse_qs(urlsplit(page.url).query)["http_response.code"] == ["503"]
            expect(table.locator("tbody th")).to_have_text(["503"])
            expect(table.locator("td")).to_have_text(["1", "2", "0"])

            page.get_by_label("Event class").select_option("3002")
            expect(group).to_have_value("project")
            expect(page.locator("input[name='http_response.code']")).to_be_hidden()
            group.select_option("status_id")
            submit.click()
            expect(table.locator("thead time")).to_have_count(3)
            expect(page.get_by_text("No matching field values.")).to_be_visible()
            assert page.evaluate("document.documentElement.scrollWidth") == width
            assert not errors, errors
            print(f"{name} {width}x{height}: navigation, counts, filtering and escaping passed")
`
