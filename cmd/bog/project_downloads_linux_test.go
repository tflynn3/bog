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

func TestProjectDownloads(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	addr, client := startupTestAddress(t)
	dir := privateDataDir(t)
	config := writeProjectFixture(t, projectDownloadFixture, 0600)
	p := startChildWithReapTimeout(t, time.Second, binary, dir, addr.String(), "", "-project-config", config)
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, startup, client, p, addr.Port)
	cancel()

	const (
		projectA = "/projects/a"
		projectB = "/projects/b"
		export   = "/export?" + volumeBounds + "&limit=1"
		query    = "/query?" + volumeBounds + "&limit=1"
		next     = "Bog-Next-Cursor"
		match    = "Jan 2 00:00:01 edge-a sshd[41]: Accepted password for ana from 192.0.2.7 port 4022 ssh2"
		neighbor = `app=db context=A2 café <script>throw "raw"</script> & result` + "\r\n"
		update   = "app=worker user=ana id=A3"
		foreign  = "app=api user=ana id=B1"
	)
	request := func(method, path, account, body string, want int) (http.Header, string) {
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
	row := func(ts, line string) store.Row {
		t.Helper()
		stamp, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			t.Fatal(err)
		}
		return store.Row{TS: stamp, Line: line}
	}
	first := row("2026-01-02T00:00:01.123456789Z", match)
	second := row("2026-01-02T00:00:03Z", neighbor)
	third := row("2026-01-02T00:00:04Z", update)
	request("POST", projectA+"/ingest", "writer", volumePayload(t, first, second), 204)
	request("POST", projectB+"/ingest", "writer", volumePayload(t, row("2026-01-02T00:00:02Z", foreign)), 204)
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
	token := assertPage(projectA+export+"&page=1", "exporter", true, first)
	resume := "&cursor=" + url.QueryEscape(token)
	queryHeaders, _ := request("GET", projectA+query+"&page=1", "analyst", "", 200)
	queryToken := queryHeaders.Get(next)
	if queryToken == "" {
		t.Fatal("query did not issue its control cursor")
	}
	analystExport := assertPage(projectA+export, "analyst", true, first)
	for _, tc := range []struct{ method, path, account string }{
		{"GET", projectA + export + resume, "peer"},
		{"GET", projectB + export + resume, "exporter"},
		{"GET", projectA + export + "&cursor=" + url.QueryEscape(queryToken), "analyst"},
		{"GET", projectA + query + "&cursor=" + url.QueryEscape(analystExport), "analyst"},
		{"DELETE", projectA + "/query?cursor=" + url.QueryEscape(analystExport), "analyst"},
	} {
		h, body := request(tc.method, tc.path, tc.account, "", 400)
		if body != "invalid cursor\n" || h.Get(next) != "" {
			t.Fatalf("foreign cursor as %s: %v %q", tc.account, h, body)
		}
	}
	if h, _ := request("GET", projectA+export+resume, "", "", 401); !strings.HasPrefix(h.Get("WWW-Authenticate"), "Basic ") {
		t.Fatalf("missing Basic challenge: %v", h)
	}
	for _, tc := range []struct{ method, path, account, body string }{
		{"GET", projectA + export + resume, "reader", ""},
		{"POST", projectA + "/export?%zz", "reader", "%zz"},
		{"GET", projectA + query, "exporter", ""},
		{"GET", "/projects/missing/export?%zz", "exporter", ""},
		{"POST", projectA + "/timeline/report", "reader", "%zz"},
		{"POST", projectA + "/timeline/report", "exporter", "%zz"},
		{"GET", projectA + "/timeline/report?%zz", "exporter", ""},
		{"POST", projectB + "/timeline/report", "analyst", "%zz"},
	} {
		h, body := request(tc.method, tc.path, tc.account, tc.body, 403)
		if body != "forbidden\n" || h.Get(next) != "" || h.Get("Content-Disposition") != "" || h.Get("Allow") != "" {
			t.Fatalf("denied download as %s: %v %q", tc.account, h, body)
		}
	}
	for _, tc := range []struct{ method, path, account, allow string }{
		{"DELETE", projectA + export + resume, "exporter", "GET"},
		{"GET", projectA + "/timeline/report?%zz", "analyst", "POST"},
	} {
		h, _ := request(tc.method, tc.path, tc.account, "", 405)
		if h.Get("Allow") != tc.allow {
			t.Fatalf("methods for %s = %q, want %q", tc.path, h.Get("Allow"), tc.allow)
		}
	}
	request("POST", projectA+"/ingest", "writer", volumePayload(t, third), 204)
	for range 2 {
		assertPage(projectA+export+resume, "exporter", false, second)
	}
	assertPage(projectA+export+"&cursor="+url.QueryEscape(analystExport), "analyst", false, second)
	request("DELETE", projectA+"/query?cursor="+url.QueryEscape(queryToken), "analyst", "", 204)
	request("GET", projectA+query+"&cursor="+url.QueryEscape(queryToken), "analyst", "", 410)
	cursor := assertPage(projectA+export, "peer", true, first)
	cursor = assertPage(projectA+export+"&cursor="+url.QueryEscape(cursor), "peer", true, second)
	assertPage(projectA+export+"&cursor="+url.QueryEscape(cursor), "peer", false, third)

	const timeline = "/timeline?" + volumeBounds + "&key=user&value=ana"
	_, reader := request("GET", projectA+timeline, "reader", "", 200)
	if !strings.Contains(reader, match) || strings.Contains(reader, `id="timeline-report-form"`) ||
		strings.Contains(reader, `name="row"`) || strings.Contains(reader, "Download incident report") {
		t.Fatalf("search-only timeline has incorrect controls: %s", reader)
	}
	_, view := request("GET", projectA+timeline, "analyst", "", 200)
	// Use the advertised form and first checkbox, keeping the second match unselected.
	_, form, ok := strings.Cut(view, `<form id="timeline-report-form" method="post" action="/projects/a/timeline/report">`)
	if !ok {
		t.Fatalf("timeline did not advertise the project report form: %s", view)
	}
	form, _, ok = strings.Cut(form, "</form>")
	if !ok || !strings.Contains(form, "Download incident report") {
		t.Fatalf("timeline report form has no submit button: %s", form)
	}
	inputs := regexp.MustCompile(`<input type="(?:hidden|checkbox)" name="([a-z]+)" value="([^"]*)">`)
	fields := url.Values{}
	for _, input := range inputs.FindAllStringSubmatch(form, -1) {
		fields.Add(input[1], html.UnescapeString(input[2]))
	}
	if len(fields) != 5 || len(fields["row"]) != 2 {
		t.Fatalf("unexpected report selection fields: %v", fields)
	}
	fields.Set("row", fields.Get("row"))
	const report = projectA + "/timeline/report"
	h, denied := request("POST", report, "reader", fields.Encode(), 403)
	if h.Get("Content-Disposition") != "" || denied != "forbidden\n" {
		t.Fatalf("search-only report denial: %v %q", h, denied)
	}
	h, attachment := request("POST", report, "analyst", fields.Encode(), 200)
	if h.Get("Content-Disposition") != `attachment; filename="incident-report.html"` ||
		h.Get("Content-Type") != "text/html; charset=utf-8" || strings.Count(attachment, "<article ") != 1 ||
		strings.Count(attachment, match) != 1 || !strings.Contains(attachment, first.TS.Format(time.RFC3339Nano)) ||
		!strings.Contains(attachment, `<dt>class_uid</dt> <dd>3002</dd>`) || !strings.Contains(html.UnescapeString(attachment), neighbor) ||
		strings.Contains(attachment, "<script>") || strings.Contains(attachment, foreign) || strings.Contains(attachment, update) ||
		strings.Contains(attachment, `href="/ui/`) {
		t.Fatalf("unexpected incident report: %v %s", h, attachment)
	}
	fields.Add("row", "unknown-selection")
	h, failed := request("POST", report, "analyst", fields.Encode(), 409)
	if h.Get("Content-Disposition") != "" || strings.Contains(failed, match) {
		t.Fatalf("stale report delivered a partial attachment: %v %q", h, failed)
	}
	// The live export captures must drain before SIGTERM releases storage locks.
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("shutdown: %v: %s", err, p.logs.String())
	}
	assertProjectLocks(t, dir, false)
}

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
