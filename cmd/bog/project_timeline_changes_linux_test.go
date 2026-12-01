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
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
	"bog/internal/wal"
)

const sharedChangesPath = "/projects/timeline/changes"
const sharedChangesQuery = sharedChangesPath + "?start=2026-01-02T00:00:00Z&split=2026-01-02T00:01:00Z&end=2026-01-02T00:02:00Z"

var sharedChangesArticles = regexp.MustCompile(`(?s)<article class="pattern-change" data-kind="([^"]+)">(.*?)</article>`)

func TestSharedTimelinePatternChangesAfterRestart(t *testing.T) {
	binary, dir := buildVolumeTestBinary(t), privateDataDir(t)
	config := writeProjectFixture(t, sharedTimelineFixture, 0600)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 5 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, dir, addr.String(), "", "-project-config", config)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	p := start()

	// Send the incident before the baseline, and append each batch in
	// descending event-time order. Both windows contain 500 rows per project.
	for _, id := range []string{"a", "b"} {
		rising, fresh, first := 3, 3, 62
		if id == "b" {
			rising, fresh, first = 2, 2, 61
		}
		baseline, incident := make([]store.Row, 500), make([]store.Row, 500)
		for i := range baseline {
			baseline[i] = projectDownloadRow(58-i%58, "routine heartbeat")
			incident[i] = projectDownloadRow(119-i%55, "routine heartbeat")
			switch {
			case i < fresh:
				incident[i] = projectDownloadRow(first+fresh-1-i, fmt.Sprintf("cache evicted shard=%d", i))
				if id == "b" && i == fresh-1 {
					incident[i].TS = incident[i].TS.Add(123456789 * time.Nanosecond)
				}
			case i < fresh+rising:
				incident[i] = projectDownloadRow(60, "retry fetch id=same")
			}
			if i == 0 {
				baseline[i] = projectDownloadRow(0, "retry fetch id=same")
			}
		}
		for _, batch := range [][]store.Row{incident, baseline} {
			slices.SortStableFunc(batch, func(a, b store.Row) int { return b.TS.Compare(a.TS) })
			ingestSharedTimelineRows(t, client, id, batch...)
		}
	}
	ingestSharedTimelineRows(t, client, "c", projectDownloadRow(0, "cache evicted shard=private"))
	waitForSharedChangesCheckpoint(t, dir, "a", "b")

	// The tail contributes the sixth incident match for Rising. The row at
	// the exclusive end would change the New total if counted.
	ingestSharedTimelineRows(t, client, "a", projectDownloadRow(65, "retry fetch id=same"),
		projectDownloadRow(120, "cache evicted shard=end"))
	read := func() string {
		t.Helper()
		return sharedTimelineResponse(t, client, http.MethodGet, sharedChangesQuery, "reader", "", 200)
	}
	before := read()
	p.stop(t)
	p = start()
	started := time.Now()
	after := read()
	t.Logf("first comparison after restart with default budgets: %s", time.Since(started))
	p.stop(t)
	if before != after {
		t.Fatal("comparison changed after restart with no intervening appends")
	}

	results := sharedChangesArticles.FindAllStringSubmatch(after, -1)
	if len(results) != 2 || results[0][1] != "New" || results[1][1] != "Rising" {
		t.Fatalf("expected one New and one Rising result, got %v", results)
	}
	assertSharedChangesSummary(t, results[0][2], "cache evicted", "0", "5", "b", "a", "2026-01-02T00:01:01.123456789Z")
	assertSharedChangesSummary(t, results[1][2], "retry fetch", "2", "6", "a", "b", "2026-01-02T00:01:00Z")
}

func waitForSharedChangesCheckpoint(t *testing.T, dir string, projects ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for _, project := range projects {
		path := filepath.Join(dir, projectDirectory, project, wal.AuthorityName)
		for {
			data, err := os.ReadFile(path)
			if err == nil {
				var selector struct{ Payload wal.Authority }
				if err := json.Unmarshal(data, &selector); err != nil {
					t.Fatal(err)
				}
				if selector.Payload.NextOrdinal == 1000 {
					break
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("checkpoint for %s did not cover 1000 rows: %v", project, ctx.Err())
			case <-tick.C:
			}
		}
	}
}

func assertSharedChangesSummary(t *testing.T, finding, label, baseline, incident, first, second, ts string) {
	t.Helper()
	firstAt := strings.Index(finding, `data-project="`+first+`"`)
	secondAt := strings.Index(finding, `data-project="`+second+`"`)
	sighting := fmt.Sprintf(`First seen in <strong>%s</strong> at <time datetime="%s">%s</time>`, first, ts, ts)
	sightingAt := strings.Index(finding, sighting)
	if !strings.Contains(finding, "<code>"+label) ||
		!strings.Contains(finding, "<dt>Baseline</dt><dd>"+baseline+"</dd>") ||
		!strings.Contains(finding, "<dt>Incident</dt><dd>"+incident+"</dd>") ||
		sightingAt < 0 || firstAt <= sightingAt || secondAt <= firstAt || strings.Contains(finding, `data-project="c"`) {
		t.Fatalf("unexpected %s summary: %s", label, finding)
	}
}

func TestSharedTimelinePatternChangesBrowser(t *testing.T) {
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
	fresh := func(second int, value string) store.Row {
		return projectDownloadRow(second, "cache <script> & evicted café shard="+value)
	}
	ingestSharedTimelineRows(t, client, "a", fresh(80, "late"), fresh(60, "first"), fresh(60, "tie"))
	ingestSharedTimelineRows(t, client, "b", fresh(64, "late"), fresh(60, "first"))
	ingestSharedTimelineRows(t, client, "c", fresh(0, "private"))
	for range 2 {
		ingestSharedTimelineRows(t, client, "b", projectDownloadRow(0, "worker retry # state=waiting"))
	}
	duplicates := make([]store.Row, 6)
	for i := range duplicates {
		duplicates[i] = projectDownloadRow(75, "worker retry # state=waiting")
	}
	ingestSharedTimelineRows(t, client, "a", duplicates...)

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", sharedChangesBrowser, chromium, client.base)
	cmd.WaitDelay = time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("pattern changes browser: %v (context %v)\n%s", err, ctx.Err(), out)
	}
}

const sharedChangesBrowser = `
import os
import sys
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

chromium, origin = sys.argv[1:]
artifact_dir = Path(os.environ["BOG_UI_ARTIFACTS_DIR"]) if "BOG_UI_ARTIFACTS_DIR" in os.environ else None
with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=chromium, args=["--no-sandbox"], timeout=10000)
    try:
        for width, height in [(1280, 800), (390, 844)]:
            ctx = browser.new_context(viewport={"width": width, "height": height},
                                      http_credentials={"username": "reader", "password": "reader", "origin": origin})
            page = ctx.new_page()
            page.set_default_timeout(8000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
            assert page.goto(origin + "/").status == 200
            page.get_by_role("link", name="Incident timeline").click()
            page.get_by_role("link", name="Pattern changes").click()
            expect(page).to_have_url(origin + "/projects/timeline/changes")
            expect(page.get_by_role("heading", name="Pattern changes")).to_be_visible()
            page.get_by_label("Start (RFC3339)").fill("2026-01-02T00:00:00Z")
            page.get_by_label("Split (RFC3339)").fill("2026-01-02T00:01:00Z")
            page.get_by_label("End (RFC3339)").fill("2026-01-02T00:02:00Z")
            page.get_by_role("button", name="Compare").click()
            findings = page.get_by_role("region", name="Results").get_by_role("article")
            expect(findings).to_have_count(2)
            fresh = findings.nth(0)
            rising = findings.nth(1)
            expect(fresh.locator("code")).to_have_text("cache < script > & evicted café shard = <*>")
            expect(fresh.locator("code").locator("*")).to_have_count(0)
            expect(fresh.locator("dd")).to_have_text(["0", "5"])
            expect(fresh.get_by_role("rowheader")).to_have_text(["a", "b"])
            expect(fresh.locator("table time")).to_have_text(["2026-01-02T00:01:00Z"] * 2)
            expect(rising.locator("dd")).to_have_text(["2", "6"])
            expect(rising.get_by_role("rowheader")).to_have_text(["a", "b"])
            expect(rising.locator("table time")).to_have_text(["2026-01-02T00:01:15Z"])
            for finding, kind, ts in [(fresh, "New", "2026-01-02T00:01:00Z"),
                                      (rising, "Rising", "2026-01-02T00:01:15Z")]:
                expect(finding).to_have_attribute("data-kind", kind)
                sighting = finding.locator(".pattern-change-first-sighting")
                expect(sighting).to_have_text(f"First seen in a at {ts}")
                expect(sighting.locator("time")).to_have_attribute("datetime", ts)
            assert page.evaluate("document.documentElement.scrollWidth") == width
            assert not errors, (width, errors)
            if artifact_dir is not None and artifact_dir.is_dir():
                page.screenshot(path=str(artifact_dir / f"pattern-changes-{width}.png"), full_page=True)
            ctx.close()
    finally:
        browser.close()
`
