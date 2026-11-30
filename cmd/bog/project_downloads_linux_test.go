//go:build linux

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/streampolicy"
)

const projectDownloadFixture = `{"projects":["a","b"],"accounts":{
	"writer":{"password":"fixture-writer","grants":{"a":["send"],"b":["send"]}},
	"exporter":{"password":"fixture-exporter","grants":{"a":["export"],"b":["export"]}},
	"peer":{"password":"fixture-peer","grants":{"a":["export"]}},
	"reader":{"password":"fixture-reader","grants":{"a":["search"]}},
	"analyst":{"password":"fixture-analyst","grants":{"a":["search","export"]}}
}}`

type projectDownloadClient func(method, path, account, body string, want int) (http.Header, string)

func startProjectDownloadServer(t *testing.T, binary string) (string, projectDownloadClient) {
	t.Helper()
	addr, client := startupTestAddress(t)
	dir := privateDataDir(t)
	config := writeProjectFixture(t, projectDownloadFixture, 0600)
	p := startChildWithReapTimeout(t, time.Second, binary, dir, addr.String(), "", "-project-config", config)
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, startup, client, p, addr.Port)
	cancel()

	t.Cleanup(func() {
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Errorf("shutdown: %v: %s", err, p.logs.String())
			return
		}
		assertProjectLocks(t, dir, false)
	})
	return client.base, func(method, path, account, body string, want int) (http.Header, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if account != "" {
			req.SetBasicAuth(account, "fixture-"+account)
		}
		if strings.Contains(path, "/timeline/report") {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		got := string(serviceResponse(t, resp))
		if resp.StatusCode != want {
			t.Fatalf("%s %s as %s = %d %q, want %d", method, path, account, resp.StatusCode, got, want)
		}
		return resp.Header, got
	}
}

var projectDownloadStart = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func projectDownloadRow(second int, line string) store.Row {
	return store.Row{TS: projectDownloadStart.Add(time.Duration(second) * time.Second), Line: line}
}

func TestProjectDownloads(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	t.Run("export snapshot", func(t *testing.T) {
		_, request := startProjectDownloadServer(t, binary)
		testProjectExport(t, request)
	})
	t.Run("bounded incident report", func(t *testing.T) {
		base, request := startProjectDownloadServer(t, binary)
		testProjectReport(t, base, request)
	})
}

const (
	projectDownloadA = "/projects/a"
	projectDownloadB = "/projects/b"
)

func testProjectExport(t *testing.T, request projectDownloadClient) {
	const (
		export = "/export?" + volumeBounds + "&limit=1"
		query  = "/query?" + volumeBounds + "&limit=1"
		next   = "Bog-Next-Cursor"
	)
	first := projectDownloadRow(1, "app=api id=A1")
	second := projectDownloadRow(2, "app=db id=A2")
	third := projectDownloadRow(3, "app=worker id=A3")
	request("POST", projectDownloadA+"/ingest", "writer", volumePayload(t, first, second), 204)
	request("POST", projectDownloadB+"/ingest", "writer", volumePayload(t, projectDownloadRow(2, "kernel: id=B1")), 204)
	assertPage := func(path, account string, wantNext bool, rows ...store.Row) string {
		t.Helper()
		h, body := request("GET", path, account, "", 200)
		token := h.Get(next)
		if h.Get("Content-Type") != "application/x-ndjson" || h.Get("Cache-Control") != "no-store" ||
			body != volumePayload(t, rows...) || (token != "") != wantNext {
			t.Fatalf("export page = %v %q, want %q with next cursor=%t", h, body, volumePayload(t, rows...), wantNext)
		}
		return token
	}
	token := assertPage(projectDownloadA+export+"&page=1", "exporter", true, first)
	resume := "&cursor=" + url.QueryEscape(token)
	queryHeaders, _ := request("GET", projectDownloadA+query+"&page=1", "analyst", "", 200)
	queryToken := queryHeaders.Get(next)
	if queryToken == "" {
		t.Fatal("query did not issue its control cursor")
	}
	analystExport := assertPage(projectDownloadA+export, "analyst", true, first)
	for _, tc := range []struct{ method, path, account string }{
		{"GET", projectDownloadA + export + resume, "peer"},
		{"GET", projectDownloadB + export + resume, "exporter"},
		{"GET", projectDownloadA + export + "&cursor=" + url.QueryEscape(queryToken), "analyst"},
		{"GET", projectDownloadA + query + "&cursor=" + url.QueryEscape(analystExport), "analyst"},
		{"DELETE", projectDownloadA + "/query?cursor=" + url.QueryEscape(analystExport), "analyst"},
	} {
		h, body := request(tc.method, tc.path, tc.account, "", 400)
		if body != "invalid cursor\n" || h.Get(next) != "" {
			t.Fatalf("foreign cursor as %s: %v %q", tc.account, h, body)
		}
	}
	if h, _ := request("GET", projectDownloadA+export+resume, "", "", 401); !strings.HasPrefix(h.Get("WWW-Authenticate"), "Basic ") {
		t.Fatalf("missing Basic challenge: %v", h)
	}
	for _, tc := range []struct{ method, path, account, body string }{
		{"GET", projectDownloadA + export + resume, "reader", ""},
		{"POST", projectDownloadA + "/export?%zz", "reader", "%zz"},
		{"GET", projectDownloadA + query, "exporter", ""},
		{"GET", "/projects/missing/export?%zz", "exporter", ""},
	} {
		h, body := request(tc.method, tc.path, tc.account, tc.body, 403)
		if body != "forbidden\n" || h.Get(next) != "" || h.Get("Content-Disposition") != "" || h.Get("Allow") != "" {
			t.Fatalf("denied download as %s: %v %q", tc.account, h, body)
		}
	}
	if h, _ := request("DELETE", projectDownloadA+export+resume, "exporter", "", 405); h.Get("Allow") != "GET" {
		t.Fatalf("export methods = %q, want GET", h.Get("Allow"))
	}
	request("POST", projectDownloadA+"/ingest", "writer", volumePayload(t, third), 204)
	for range 2 {
		assertPage(projectDownloadA+export+resume, "exporter", false, second)
	}
	assertPage(projectDownloadA+export+"&cursor="+url.QueryEscape(analystExport), "analyst", false, second)
	request("DELETE", projectDownloadA+"/query?cursor="+url.QueryEscape(queryToken), "analyst", "", 204)
	request("GET", projectDownloadA+query+"&cursor="+url.QueryEscape(queryToken), "analyst", "", 410)
	cursor := assertPage(projectDownloadA+export+"&page=1", "peer", true, first)
	cursor = assertPage(projectDownloadA+export+"&cursor="+url.QueryEscape(cursor), "peer", true, second)
	assertPage(projectDownloadA+export+"&cursor="+url.QueryEscape(cursor), "peer", false, third)
}

func testProjectReport(t *testing.T, base string, request projectDownloadClient) {
	const (
		match    = "Jan 2 00:00:01 edge-a sshd[41]: Accepted password for ana from 192.0.2.7 port 4022 ssh2"
		neighbor = "app=db context=A2"
		foreign  = "app=api user=ana id=B1"
		timeline = projectDownloadA + "/timeline?" + volumeBounds + "&key=user&value=ana"
		report   = projectDownloadA + "/timeline/report"
		owner    = `form="timeline-report-form"`
	)
	first := projectDownloadRow(1, match)
	request("POST", projectDownloadA+"/ingest", "writer", volumePayload(t, first, projectDownloadRow(3, neighbor)), 204)
	request("POST", projectDownloadB+"/ingest", "writer", volumePayload(t, projectDownloadRow(2, foreign)), 204)
	_, reader := request("GET", timeline, "reader", "", 200)
	if !strings.Contains(reader, match) || strings.Contains(reader, `id="timeline-report-form"`) ||
		strings.Contains(reader, `name="row"`) || strings.Contains(reader, "Download incident report") {
		t.Fatalf("search-only timeline has incorrect controls: %s", reader)
	}
	h, view := request("GET", timeline, "analyst", "", 200)
	if h.Get("Bog-Timeline-Watch") == "" || h.Get("Bog-Timeline-Revision") != "0" ||
		!strings.Contains(view, neighbor) || strings.Contains(view, foreign) {
		t.Fatalf("unexpected project timeline baseline: %v %s", h, view)
	}
	before, results, foundResults := strings.Cut(view, `<section id="timeline-results"`)
	results, _, closedResults := strings.Cut(results, "</section>")
	_, form, foundForm := strings.Cut(before, `<form id="timeline-report-form" method="post" action="`+report+`">`)
	form, _, closedForm := strings.Cut(form, "</form>")
	if !foundResults || !closedResults || !foundForm || !closedForm || strings.Contains(form, owner) ||
		!strings.Contains(results, `<button type="submit" `+owner+`>Download incident report</button>`) {
		t.Fatalf("timeline did not advertise a separate report form with a form-owned download button: %s", view)
	}
	hidden := regexp.MustCompile(`<input type="hidden" name="([a-z]+)" value="([^"]*)">`)
	fields := url.Values{}
	for _, input := range hidden.FindAllStringSubmatch(form, -1) {
		fields.Add(input[1], html.UnescapeString(input[2]))
	}
	wantFields, err := url.ParseQuery(volumeBounds + "&key=user&value=ana")
	if err != nil {
		t.Fatal(err)
	}
	if fields.Encode() != wantFields.Encode() {
		t.Fatalf("advertised filters = %v, want %v", fields, wantFields)
	}
	articles := regexp.MustCompile(`(?s)<article data-row-id="[^"]+" class="timeline-match">(.*?)</article>`)
	matches := articles.FindAllStringSubmatch(results, -1)
	if len(matches) != 1 {
		t.Fatalf("expected one result article: %s", results)
	}
	article := matches[0][1]
	ts := first.TS.Format(time.RFC3339Nano)
	stamp := `<time datetime="` + ts + `">` + ts + `</time>`
	if strings.Count(article, "<pre>") != 1 || strings.Contains(article, neighbor) ||
		!strings.Contains(article, `<tr><th scope="row">Match</th><td>`+stamp+`<pre>`+match+`</pre></td></tr>`) {
		t.Fatalf("expected one Match row with its timestamp and exact raw line: %s", article)
	}
	checkboxes := regexp.MustCompile(`<input type="checkbox" name="row" value="([0-9a-f]{64})" ` + owner + `>`)
	selection := checkboxes.FindAllStringSubmatch(article, -1)
	if len(selection) != 1 || strings.Count(view, `name="row"`) != 1 {
		t.Fatalf("expected one form-owned selection control in the matching article: %s", results)
	}
	fields.Set("row", selection[0][1])

	for _, account := range []string{"reader", "exporter"} {
		h, denied := request("POST", report, account, fields.Encode(), 403)
		if h.Get("Content-Disposition") != "" || denied != "forbidden\n" {
			t.Fatalf("report denial as %s: %v %q", account, h, denied)
		}
	}
	h, attachment := request("POST", report, "analyst", fields.Encode(), 200)
	if h.Get("Content-Disposition") != `attachment; filename="incident-report.html"` ||
		h.Get("Content-Type") != "text/html; charset=utf-8" || strings.Count(attachment, "<article ") != 1 ||
		strings.Count(attachment, match) != 1 || !strings.Contains(attachment, stamp) ||
		!strings.Contains(attachment, `<th scope="row">Match</th><td><pre>`+match+`</pre>`) ||
		!strings.Contains(attachment, `<th scope="row">Next</th><td><pre>`+neighbor+`</pre>`) ||
		!strings.Contains(attachment, `<dt>class_uid</dt> <dd>3002</dd>`) ||
		strings.Contains(attachment, foreign) || strings.Contains(attachment, "<script") ||
		strings.Contains(attachment, "href=") || strings.Contains(attachment, "src=") {
		t.Fatalf("unexpected incident report: %v %s", h, attachment)
	}
	fields.Add("row", "unknown-selection")
	h, failed := request("POST", report, "analyst", fields.Encode(), 409)
	if h.Get("Content-Disposition") != "" || strings.Contains(failed, match) || strings.Contains(failed, neighbor) {
		t.Fatalf("stale report delivered a partial attachment: %v %q", h, failed)
	}
	for _, tc := range []struct{ method, path, account, body string }{
		{"POST", report, "reader", "%zz"},
		{"POST", report, "exporter", "%zz"},
		{"GET", report + "?%zz", "exporter", ""},
		{"POST", projectDownloadB + "/timeline/report", "analyst", "%zz"},
	} {
		h, body := request(tc.method, tc.path, tc.account, tc.body, 403)
		if body != "forbidden\n" || h.Get("Content-Disposition") != "" || h.Get("Allow") != "" {
			t.Fatalf("denied report as %s: %v %q", tc.account, h, body)
		}
	}
	if h, _ := request("GET", report+"?%zz", "analyst", "", 405); h.Get("Allow") != "POST" {
		t.Fatalf("report methods = %q, want POST", h.Get("Allow"))
	}

	t.Run("Browser", func(t *testing.T) {
		checkProjectReportBrowser(t, base+timeline, match, neighbor, foreign)
	})
}

func checkProjectReportBrowser(t *testing.T, timeline, match, neighbor, foreign string) {
	t.Helper()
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
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-c", projectReportBrowser, chromium, timeline, match, neighbor, foreign)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 2 * time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("project report browser: %v (context: %v)\n%s", err, ctx.Err(), out)
	}
}

const projectReportBrowser = `
import base64
import json
import os
from pathlib import Path
import sys
from urllib.parse import parse_qsl, urlsplit

from playwright.sync_api import expect, sync_playwright

chromium, timeline, match, neighbor, foreign = sys.argv[1:]
repair = 'app=db context=backfill <script>throw "raw"</script> & result'
new_match = 'app=worker user=ana id=A3'
artifacts = Path(os.environ.get("BOG_UI_ARTIFACTS_DIR", "."))
credentials = {"username": "analyst", "password": "fixture-analyst"}
origin = urlsplit(timeline)
filters = dict(parse_qsl(origin.query))
auth = base64.b64encode(b"writer:fixture-writer").decode("ascii")

def ingest(page, second, line):
    response = page.request.post(f"{origin.scheme}://{origin.netloc}/projects/a/ingest",
                                 headers={"Authorization": f"Basic {auth}"},
                                 data=json.dumps({"ts": f"2026-01-02T00:00:0{second}Z", "line": line}) + "\n",
                                 timeout=2000)
    assert response.status == 204, response.status

with sync_playwright() as playwright:
    browser = playwright.chromium.launch(executable_path=chromium, args=["--no-sandbox"], timeout=10000)
    with browser.new_context(http_credentials=credentials, java_script_enabled=False) as context:
        page = context.new_page()
        page.set_default_timeout(6000)
        assert page.goto(timeline).status == 200
        result = page.locator("#timeline-results > article")
        expect(result.locator("pre")).to_have_text(match)
        expect(result.get_by_role("checkbox")).to_have_count(1)
        result.get_by_role("checkbox").check()
        page.get_by_label("Value").fill("unsubmitted")
        with page.expect_download() as download:
            page.get_by_role("button", name="Download incident report").click()
        assert download.value.suggested_filename == "incident-report.html"
        html = download.value.path().read_text(encoding="utf-8")
        assert html.count(match) == 1 and neighbor in html and foreign not in html

    with browser.new_context(http_credentials=credentials, viewport={"width": 1280, "height": 800}) as context:
        page = context.new_page()
        page.set_default_timeout(6000)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
        assert page.goto(timeline).status == 200
        results = page.locator("#timeline-results")
        result = results.locator("article").first
        checkbox = result.get_by_role("checkbox")
        adjacent = results.locator(":scope > .timeline-adjacent").first
        form = page.locator("#timeline-report-form")
        submit = results.get_by_role("button", name="Download incident report")
        expect(form.locator("#timeline-results, button, input[type=checkbox]")).to_have_count(0)
        expect(adjacent).to_be_hidden()
        result.locator("summary").click()
        expect(adjacent.locator("pre")).to_have_text(neighbor)
        expect(result.locator("dd").first).to_have_text("3002")
        checkbox.check()
        token = checkbox.input_value()
        row_id = result.get_attribute("data-row-id")
        page.get_by_role("button", name="Watch", exact=True).click()
        checkbox.focus()

        ingest(page, 2, repair)
        expect(adjacent.locator("pre")).to_have_text(repair, timeout=8000)
        expect(result).to_have_attribute("data-row-id", row_id)
        expect(result.locator("pre")).to_have_text(match)
        expect(checkbox).to_be_checked()
        expect(checkbox).to_be_focused()
        expect(checkbox).to_have_value(token)
        assert form.evaluate("form => Object.fromEntries(new FormData(form))") == {**filters, "row": token}
        expect(adjacent.locator("script")).to_have_count(0)
        page.get_by_role("button", name="Stop Watch").click()
        for width, height in ((1280, 800), (390, 844)):
            page.set_viewport_size({"width": width, "height": height})
            assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
            if os.environ.get("BOG_UI_ARTIFACTS_DIR") and artifacts.is_dir():
                page.screenshot(path=artifacts / f"project-timeline-{width}.png")

        # Exercise a changed selection token in a refreshed article with the same stable ID.
        replacement = ("1" if token[0] == "0" else "0") + token[1:]

        def replace_token(route):
            response = route.fetch(timeout=5000)
            if response.status == 200:
                body = response.text()
                field = f'name="row" value="{token}"'
                assert body.count(field) == 1, field
                route.fulfill(response=response, body=body.replace(field, f'name="row" value="{replacement}"'))
            else:
                route.fulfill(response=response)

        watch_route = "**/projects/a/timeline/watch?*"
        page.route(watch_route, replace_token)
        page.get_by_role("button", name="Resume Watch").click()
        ingest(page, 4, new_match)
        expect(checkbox).to_have_value(replacement, timeout=8000)
        page.get_by_role("button", name="Stop Watch").click()
        page.unroute(watch_route, replace_token)
        expect(results.locator("input:checked")).to_have_count(0)
        prompt = form.locator("#timeline-report-selection")
        expect(prompt).to_contain_text("Select entries again")
        expect(submit).to_be_disabled()
        assert form.evaluate("""form => {
            let prevented = false;
            form.addEventListener('submit', event => { prevented = event.defaultPrevented; }, {once: true});
            form.requestSubmit();
            return prevented;
        }"""), "invalidated selection did not block submission"

        new_result = results.locator("article").filter(has_text=new_match)
        new_checkbox = new_result.get_by_role("checkbox")
        new_checkbox.check()
        expect(prompt).to_be_empty()
        expect(submit).to_be_enabled()
        assert form.evaluate("form => Object.fromEntries(new FormData(form))") == {**filters, "row": new_checkbox.input_value()}
        with page.expect_download() as download:
            submit.click()
        assert download.value.suggested_filename == "incident-report.html"
        report = download.value.path().read_text(encoding="utf-8")
        assert report.count(new_match) == 1 and neighbor in report and match not in report and foreign not in report
        assert not errors, errors
    browser.close()
`

type projectDownloadSource struct {
	beforeScan func(context.Context) error
	pinned     atomic.Int32
	expired    atomic.Bool
}

func (*projectDownloadSource) PageScanBytes(httpapi.PageRequest) uint64 { return 1024 }

func (s *projectDownloadSource) Page(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	if s.beforeScan != nil {
		if err := s.beforeScan(ctx); err != nil {
			return httpapi.PageResult{}, err
		}
	}
	if err := work.Charge(1); err != nil {
		return httpapi.PageResult{}, err
	}
	if req.Capture != "" && s.expired.Load() {
		return httpapi.PageResult{}, httpapi.ErrCaptureExpired
	}
	first := httpapi.PageRow{Position: "first", Row: store.Row{TS: req.Filter.Start.Add(time.Second), Line: "user=ana id=fixture"}}
	second := httpapi.PageRow{Position: "second", Row: store.Row{TS: req.Filter.Start.Add(2 * time.Second), Line: "neighbor"}}
	if req.After == first.Position {
		return httpapi.PageResult{Rows: []httpapi.PageRow{second}}, nil
	}
	s.pinned.Add(1)
	if req.Limit == 1 {
		return httpapi.PageResult{Capture: "snapshot", Rows: []httpapi.PageRow{first}, More: true}, nil
	}
	return httpapi.PageResult{Capture: "snapshot", Rows: []httpapi.PageRow{first, second}}, nil
}

func (s *projectDownloadSource) Release(string) error {
	s.pinned.Add(-1)
	return nil
}

func newProjectDownloadAPI(t *testing.T, source httpapi.PageSource) (http.Handler, func(uint64, bool)) {
	t.Helper()
	policy := &streampolicy.Engine{}
	scope := httpapi.ProjectScope("a")
	activate := func(revision uint64, export bool) {
		t.Helper()
		if err := policy.Activate(streampolicy.Revision{
			Number:  revision,
			Streams: []streampolicy.StreamPolicy{{Scope: scope}},
			Grants:  []streampolicy.Grant{{Principal: "analyst", Scope: scope, Query: true, Export: export}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	activate(1, true)
	limits := httpapi.DefaultQueryResourceLimits()
	limits.Captures = 1
	shared := httpapi.NewProjectQueryResources(limits, 1, func() { t.Error("unexpected uncertain append") })
	api := httpapi.NewWithPageSourceAndQueryResources(source, nil, 64<<10, 1, 64<<10, limits, shared)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := api.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	creds := map[string][32]byte{"analyst": sha256.Sum256([]byte("fixture-analyst"))}
	return httpapi.NewProjectHandler(policy, creds, map[string]httpapi.ProjectHandlers{"a": {API: api}}), activate
}

func projectDownloadRequest(ctx context.Context, method, path, body string) *http.Request {
	r := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	r.SetBasicAuth("analyst", "fixture-analyst")
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func TestProjectDownloadPublication(t *testing.T) {
	const export = "/projects/a/export?" + volumeBounds + "&limit=1"
	const next = "Bog-Next-Cursor"
	for _, operation := range []string{"opening", "continuation", "report"} {
		t.Run(operation, func(t *testing.T) {
			entered, proceed := make(chan struct{}), make(chan struct{})
			var armed atomic.Bool
			source := &projectDownloadSource{beforeScan: func(ctx context.Context) error {
				if armed.CompareAndSwap(true, false) {
					close(entered)
					select {
					case <-proceed:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}}
			handler, activate := newProjectDownloadAPI(t, source)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			serve := func(method, path, body string) *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, projectDownloadRequest(ctx, method, path, body))
				return w
			}
			method, path, body := "GET", export+"&page=1", ""
			var wantPinned int32
			switch operation {
			case "continuation":
				open := serve(method, path, "")
				token := open.Header().Get(next)
				if open.Code != 200 || token == "" {
					t.Fatalf("opening export = %d %q", open.Code, open.Body)
				}
				path, wantPinned = export+"&cursor="+url.QueryEscape(token), 1
			case "report":
				id := sha256.Sum256([]byte("first"))
				method, path = "POST", "/projects/a/timeline/report"
				body = volumeBounds + "&key=user&value=ana&row=" + hex.EncodeToString(id[:])
			}
			armed.Store(true)
			result := make(chan *httptest.ResponseRecorder, 1)
			go func() { result <- serve(method, path, body) }()
			select {
			case <-entered:
			case out := <-result:
				t.Fatalf("download finished before the scan: %d %q", out.Code, out.Body)
			case <-ctx.Done():
				t.Fatal("waiting for download scan:", ctx.Err())
			}
			out := serve("GET", "/projects/a/query?"+volumeBounds, "")
			if out.Code != 503 || out.Body.String() != "query capacity exhausted\n" {
				t.Fatalf("download did not hold the shared query slot: %d %q", out.Code, out.Body)
			}
			activate(2, false)
			close(proceed)
			select {
			case out = <-result:
			case <-ctx.Done():
				t.Fatal("waiting for denied publication:", ctx.Err())
			}
			if out.Code != 403 || out.Body.String() != "forbidden\n" ||
				out.Header().Get(next) != "" || out.Header().Get("Content-Disposition") != "" {
				t.Fatalf("revoked publication = %d %v %q", out.Code, out.Header(), out.Body)
			}
			if got := source.pinned.Load(); got != wantPinned {
				t.Fatalf("after denied publication, %d captures are pinned, want %d", got, wantPinned)
			}

			activate(3, true)
			out = serve(method, path, body)
			if out.Code != 200 {
				t.Fatalf("download after restoring grants = %d %q", out.Code, out.Body)
			}
			if operation == "continuation" {
				source.expired.Store(true)
				out = serve(method, path, body)
				if out.Code != 410 || out.Body.String() != "query capture expired\n" ||
					out.Header().Get(next) != "" || source.pinned.Load() != 0 {
					t.Fatalf("expired export = %d %v %q with %d captures", out.Code, out.Header(), out.Body, source.pinned.Load())
				}
			}
		})
	}
}

func TestProjectExportOpeningRequestTargetLimit(t *testing.T) {
	const export = "/projects/a/export?" + volumeBounds
	handler, _ := newProjectDownloadAPI(t, &projectDownloadSource{})
	opening := httptest.NewRecorder()
	handler.ServeHTTP(opening, projectDownloadRequest(t.Context(), "GET", export+"&limit=1", ""))
	token := opening.Header().Get("Bog-Next-Cursor")
	if opening.Code != 200 || token == "" {
		t.Fatalf("opening export = %d %q", opening.Code, opening.Body)
	}
	// The request lies just outside the opening limit with its project path,
	// and just inside it if the router rewrites RequestURI to /export.
	maxTarget := (1 << 20) - 4096 - len(token)
	for _, page := range []string{"", "&page=1"} {
		prefix := export + page + "&contains="
		path := prefix + strings.Repeat("x", maxTarget+1-len(prefix))
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, projectDownloadRequest(t.Context(), "GET", path, ""))
		if out.Code != 400 || out.Body.String() != "query too large for continuation\n" || out.Header().Get("Bog-Next-Cursor") != "" {
			t.Fatalf("oversized opening with %q = %d %v %q", page, out.Code, out.Header(), out.Body)
		}
	}
}
