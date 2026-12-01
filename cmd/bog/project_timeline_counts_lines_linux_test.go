//go:build linux

package main

import (
	"context"
	"fmt"
	"html"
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

func init() {
	// The existing count fixture reads the decimal cell text. Include the
	// link around positive counts while keeping its two numeric captures.
	countCell = regexp.MustCompile(`<td data-count="([0-9]+)">(?:<a href="[^"]+">)?([0-9]+)(?:</a>)?</td>`)
}

const sharedCountLinesFixture = `"projects":["api","web","private"],"accounts":{
	"writer":{"password":"writer","grants":{"api":["send"],"web":["send"],"private":["send"]}},
	"reader":{"password":"reader","grants":{"api":["search"],"web":["search"]}},
	"webreader":{"password":"webreader","grants":{"web":["search"]}}
}`

const sharedCountLinesMapping = `{"mappings":[{"class_uid":3002,"pattern":"^auth user=(?P<u>[^ ]+) status=(?P<s>[12]) ","fields":{"user.name":"${u}","status_id":"${s}"}}]}`

const sharedCountLinesQuery = "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:10.3Z&step=60&class_uid=3002&user.name=%3Ccaf%C3%A9%3E%26&status_id=2"

func startSharedCountLinesServer(t *testing.T, extra ...string) (serviceClient, *child) {
	t.Helper()
	binary := buildVolumeTestBinary(t)
	mapping := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(mapping, []byte(sharedCountLinesMapping), 0600); err != nil {
		t.Fatal(err)
	}
	config := writeProjectFixture(t, fmt.Sprintf(`{%s,"project_options":{"api":{"ocsf_mappings":%q},"web":{"ocsf_mappings":%q},"private":{"ocsf_mappings":%q}}}`,
		sharedCountLinesFixture, mapping, mapping, mapping), 0600)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	flags := append([]string{"-project-config", config, "-query-concurrency=1"}, extra...)
	p := startChildWithReapTimeout(t, 2*time.Second, binary, privateDataDir(t), addr.String(), "", flags...)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, ctx, client, p, addr.Port)
	return client, p
}

func sharedCountLineRow(n int) store.Row {
	row := projectDownloadRow(60, fmt.Sprintf("auth user=<café>& status=2 n=%d <b>raw & unmodified</b>\t  ", n))
	row.TS = row.TS.Add(time.Duration(n) * 100 * time.Millisecond)
	return row
}

func seedSharedCountLines(t *testing.T, client serviceClient) {
	t.Helper()
	rows := make([]store.Row, 102)
	for n := range rows {
		rows[n] = sharedCountLineRow(n)
	}
	ingestSharedTimelineRows(t, client, "api", rows...)
	ingestSharedTimelineRows(t, client, "web", sharedCountLineRow(102),
		projectDownloadRow(61, "auth user=<café>& status=1 other outcome"),
		projectDownloadRow(61, "auth user=other status=2 other user\x00 café\r  "))
	ingestSharedTimelineRows(t, client, "private", sharedCountLineRow(1))
}

var sharedCountLineHTML = regexp.MustCompile(`(?s)<article data-project="([^"]+)">.*?<time datetime="([^"]+)">.*?<pre>(.*?)</pre>\s*</article>`)

func checkSharedCountLines(t *testing.T, body string, start, end int) {
	t.Helper()
	rows := sharedCountLineHTML.FindAllStringSubmatch(body, -1)
	if len(rows) != end-start || strings.Count(body, "<article") != end-start {
		t.Fatalf("got %d rows, want %d: %.1500s", len(rows), end-start, body)
	}
	for i, match := range rows {
		n := i + start
		project := "api"
		if n == 102 {
			project = "web"
		}
		row := sharedCountLineRow(n)
		if match[1] != project || match[2] != row.TS.Format(time.RFC3339Nano) || html.UnescapeString(match[3]) != row.Line ||
			strings.Contains(match[3], "<b>") {
			t.Fatalf("row n=%d = %q, want %s %s %q", n, match[1:], project, row.TS, row.Line)
		}
	}
}

func sharedCountCellLink(t *testing.T, body, count string) *url.URL {
	t.Helper()
	pattern := regexp.MustCompile(`<td data-count="` + count + `"><a href="([^"]+)">` + count + `</a></td>`)
	matches := pattern.FindAllStringSubmatch(body, -1)
	if len(matches) != 1 {
		t.Fatalf("want one link for %s, got %d: %.2500s", count, len(matches), body)
	}
	u, err := url.Parse(html.UnescapeString(matches[0][1]))
	if err != nil {
		t.Fatal(err)
	}
	if u.Path != sharedCountPath+"/lines" || u.IsAbs() || u.Host != "" {
		t.Fatalf("invalid count link %s", u)
	}
	return u
}

func TestSharedProjectTimelineCountLinesListener(t *testing.T) {
	client, p := startSharedCountLinesServer(t)
	seedSharedCountLines(t, client)
	get := func(path, account string, status int) string {
		t.Helper()
		return sharedTimelineResponse(t, client, http.MethodGet, path, account, "", status)
	}

	body := get(sharedCountPath+sharedCountLinesQuery+"&group=status_id", "reader", 200)
	assertCountTable(t, body, map[string][]int{"2": {0, 103}})
	if !strings.Contains(body, `<td data-count="0">0</td>`) {
		t.Fatal("zero cell must be plain text")
	}
	link := sharedCountCellLink(t, body, "103")
	q := link.Query()
	if q.Get("start") != "2026-01-02T00:01:00Z" || q.Get("end") != "2026-01-02T00:01:10.3Z" ||
		q.Get("class_uid") != "3002" || q.Get("group") != "status_id" || q.Get("series") != "2" ||
		q.Get("user.name") != "<café>&" || q.Get("status_id") != "2" || q.Has("step") {
		t.Fatalf("incorrect cell selection %s", link)
	}
	body = get(link.RequestURI(), "reader", 200)
	if !strings.Contains(body, "Showing newest 100 of 103") {
		t.Fatal("missing exact total from truncated result")
	}
	checkSharedCountLines(t, body, 3, 103)
	checkSharedCountLines(t, get(link.RequestURI(), "webreader", 200), 102, 103)
	get(link.RequestURI(), "", 401)
	get(link.RequestURI(), "writer", 403)
	get(link.RequestURI()+"&series=1", "reader", 400)
	sharedTimelineResponse(t, client, http.MethodPost, link.RequestURI(), "reader", "", 405)

	q.Set("end", "2026-01-02T00:01:00.3Z")
	checkSharedCountLines(t, get(link.Path+"?"+q.Encode(), "reader", 200), 0, 3)
	q.Set("end", link.Query().Get("end"))
	q.Set("series", "1")
	if empty := get(link.Path+"?"+q.Encode(), "reader", 200); !strings.Contains(empty, "No matching lines.") {
		t.Fatalf("selector overrode same-field predicate: %.1500s", empty)
	}
	body = get(sharedCountPath+sharedCountLinesQuery+"&group=project", "reader", 200)
	api := sharedCountCellLink(t, body, "102")
	get(api.RequestURI(), "webreader", 403)
	checkSharedCountLines(t, get(api.RequestURI(), "reader", 200), 2, 102)

	// The replay observes appends made after the count was rendered.
	ingestSharedTimelineRows(t, client, "web", sharedCountLineRow(101))
	body = get(link.RequestURI(), "webreader", 200)
	if strings.Count(body, `<article data-project="web">`) != 2 || !strings.Contains(body, "n=101") {
		t.Fatalf("replay did not see fresh append: %.2000s", body)
	}
	p.stop(t)
}

func TestSharedProjectTimelineCountLinesRefusal(t *testing.T) {
	client, p := startSharedCountLinesServer(t, "-query-max-response-bytes=1800")
	seedSharedCountLines(t, client)
	path := sharedCountPath + "/lines?start=2026-01-02T00:01:00Z&end=2026-01-02T00:01:10.3Z&class_uid=3002&group=status_id&series=2"
	if body := sharedTimelineResponse(t, client, http.MethodGet, path, "reader", "", 503); body != "query response capacity exhausted\n" {
		t.Fatalf("expected an atomic refusal, got %q", body)
	}
	p.stop(t)
}

func TestSharedProjectTimelineCountLinesBrowser(t *testing.T) {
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
	client, p := startSharedCountLinesServer(t)
	seedSharedCountLines(t, client)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", sharedCountLinesBrowser, chromium, client.base, sharedCountLinesQuery)
	cmd.WaitDelay = time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("count lines browser: %v (context: %v)\n%s", err, ctx.Err(), out)
	} else {
		t.Logf("%s", out)
	}
	p.stop(t)
}

const sharedCountLinesBrowser = `
import os
from pathlib import Path
import sys
from urllib.parse import parse_qs, urlencode, urlsplit

from playwright.sync_api import expect, sync_playwright

chromium, origin, count_query = sys.argv[1:]
counts = origin + "/projects/timeline/counts"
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

            assert page.goto(counts + count_query + "&group=status_id").status == 200
            link = page.get_by_role("link", name="103", exact=True)
            expect(link).to_have_count(1)
            expect(page.locator('td[data-count="0"] a')).to_have_count(0)
            assert page.evaluate("document.documentElement.scrollWidth") == width
            if artifacts and Path(artifacts).is_dir():
                page.screenshot(path=Path(artifacts) / f"event-count-link-{name}.png")
            link.click()
            expect(page.get_by_role("heading", name="Original lines")).to_be_visible()
            expect(page.get_by_role("status")).to_have_text("Showing newest 100 of 103")
            rows = page.get_by_role("article")
            expect(rows).to_have_count(100)
            expect(rows.last).to_have_attribute("data-project", "web")
            expect(rows.last.locator("time")).to_have_attribute("datetime", "2026-01-02T00:01:10.2Z")
            assert rows.locator("pre").all_text_contents() == [
                f"auth user=<café>& status=2 n={n} <b>raw & unmodified</b>\t  " for n in range(3, 103)
            ]
            expect(rows.locator("pre b")).to_have_count(0)
            assert page.evaluate("document.documentElement.scrollWidth") == width
            if artifacts and Path(artifacts).is_dir():
                page.screenshot(path=Path(artifacts) / f"event-count-lines-{name}.png")

            selection = parse_qs(urlsplit(page.url).query)
            selection["user.name"] = ["other"]
            assert page.goto(counts + "/lines?" + urlencode(selection, doseq=True)).status == 200
            expect(rows).to_have_count(1)
            assert rows.locator("pre").text_content() == "auth user=other status=2 other user\x00 café\r  "
            assert not errors, errors
            print(f"{name} {width}x{height}: links, ordering, raw text and layout passed")
`
