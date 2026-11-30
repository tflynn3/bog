package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"bog/internal/store"
	"bog/internal/streampolicy"
)

const reportFormType = "application/x-www-form-urlencoded"

func sharedReportTestRequest(ctx context.Context, account string, form url.Values) *http.Request {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, projectTimelineReportPath, strings.NewReader(form.Encode()))
	if account != "" {
		r.SetBasicAuth(account, "fixture")
	}
	r.Header.Set("Content-Type", reportFormType)
	return r
}

func sharedReportTestPost(ctx context.Context, h http.Handler, account string, form url.Values) *httptest.ResponseRecorder {
	out := httptest.NewRecorder()
	h.ServeHTTP(out, sharedReportTestRequest(ctx, account, form))
	return out
}

func sharedReportTestTokens(t *testing.T, h *projectHandler, account string, wantProjects ...string) (url.Values, []string) {
	t.Helper()
	filter := reportTestForm()
	out := sharedTimelineTestGet(t, h, projectTimelinePath+"?"+filter.Encode(), account)
	_, form, found := strings.Cut(out.Body.String(), `<form id="timeline-report-form" method="post" action="`+projectTimelineReportPath+`">`)
	form, _, closed := strings.Cut(form, "</form>")
	if out.Code != 200 || !found || !closed || reportTestFields(form).Encode() != filter.Encode() {
		t.Fatalf("report form = %d %s", out.Code, out.Body)
	}
	input := regexp.MustCompile(`name="row" value="([^"]+)" form="timeline-report-form"`)
	var tokens, projects []string
	for _, match := range input.FindAllStringSubmatch(out.Body.String(), -1) {
		id, ok := projectTimelineReportProject(match[1])
		if !ok {
			t.Fatalf("unparseable selection %q", match[1])
		}
		tokens = append(tokens, match[1])
		projects = append(projects, id)
	}
	if !slices.Equal(projects, wantProjects) {
		t.Fatalf("selectable projects = %v, want %v", projects, wantProjects)
	}
	return reportTestFields(form), tokens
}

func TestSharedTimelineReportSelectionAndAuthorization(t *testing.T) {
	a, b, c := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
	a.append(1, "a before <b>&")
	a.append(2, "a user=ana action=deploy")
	a.append(3, "a after")
	a.append(4, "a user=ana action=retry")
	b.append(1, "b before <b>&")
	const ssh = "Jan  2 00:00:02 edge-b sshd[42]: Accepted password for ana from 192.0.2.42 port 2222 ssh2"
	b.append(2, ssh)
	b.append(3, "b after")
	c.append(2, "private user=ana")
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, c)
	form, tokens := sharedReportTestTokens(t, h, "analyst", "a", "b", "a")
	if view := sharedTimelineTestGet(t, h, projectTimelinePath+"?"+form.Encode(), "analyst"); !strings.Contains(view.Body.String(), "private user=ana") {
		t.Fatal("search-only project missing from the displayed window")
	}
	form["row"] = []string{tokens[1], tokens[0], tokens[1]}
	out := sharedReportTestPost(t.Context(), h, "analyst", form)
	body := out.Body.String()
	if out.Code != 200 || out.Header().Get("Content-Disposition") != `attachment; filename="incident-report.html"` ||
		out.Header().Get("Content-Type") != "text/html; charset=utf-8" || out.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("report = %d %v %s", out.Code, out.Header(), body)
	}
	articles := strings.Split(body, "<article ")[1:]
	if len(articles) != 2 || strings.Contains(body, "private user=ana") || strings.Contains(body, "action=retry") ||
		strings.Contains(body, "<b>") || strings.Contains(body, "<script") || strings.Contains(body, "<link") {
		t.Fatalf("unexpected offline report: %s", body)
	}
	for i, project := range []string{"a", "b"} {
		line := []string{"a user=ana action=deploy", ssh}[i]
		for _, fragment := range []string{`data-project="` + project + `"`, "<strong>" + project + "</strong>",
			`<time datetime="2026-01-02T00:00:02Z">`, "<pre>" + project + " before &lt;b&gt;&amp;</pre>",
			"<pre>" + line + "</pre>", "<pre>" + project + " after</pre>"} {
			if !strings.Contains(articles[i], fragment) {
				t.Errorf("entry for %s lacks %q", project, fragment)
			}
		}
	}
	for _, fragment := range []string{"class_uid</dt> <dd>3002", "user.name</dt> <dd>ana", "status_id</dt> <dd>1"} {
		if !strings.Contains(articles[1], fragment) {
			t.Errorf("SSH entry lacks %q", fragment)
		}
	}

	_, lead := sharedReportTestTokens(t, h, "lead", "a", "b", "c", "a")
	mixed, allowed := sharedReportTestTokens(t, h, "mixed", "a", "a")
	mixed.Set("value", "nobody") // Even a stale allowed row must yield to a forbidden project.
	for _, i := range []int{1, 2} {
		mixed["row"] = []string{allowed[0], lead[i]}
		opens := a.opens.Load() + b.opens.Load() + c.opens.Load()
		result := sharedReportTestPost(t.Context(), h, "mixed", mixed)
		assertReportTestError(t, result, 403, "forbidden\n")
		if result.Body.String() != "forbidden\n" || a.opens.Load()+b.opens.Load()+c.opens.Load() != opens {
			t.Fatal("forbidden selection reached window lookup or exposed log text")
		}
	}
	mixed["row"] = allowed[:1]
	assertReportTestError(t, sharedReportTestPost(t.Context(), h, "mixed", mixed), 409, "fresh selection")
	assertSharedTimelineDrained(t, h, a, b, c)
}

func TestSharedTimelineReportUsesFullSearchWindow(t *testing.T) {
	a, b, c := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
	a.append(1, "user=ana eviction")
	b.append(3, "user=ana retained")
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, c)
	form, tokens := sharedReportTestTokens(t, h, "analyst", "a", "b")
	for i := range timelineMatchLimit - 1 {
		c.append(2, fmt.Sprintf("user=ana search-only %d", i))
	}
	form["row"] = tokens
	assertReportTestError(t, sharedReportTestPost(t.Context(), h, "analyst", form), 409, "fresh selection")
	form["row"] = tokens[1:]
	if out := sharedReportTestPost(t.Context(), h, "analyst", form); out.Code != 200 ||
		!strings.Contains(out.Body.String(), "user=ana retained") || strings.Contains(out.Body.String(), "search-only") {
		t.Fatalf("retained row = %d %s", out.Code, out.Body)
	}
	assertSharedTimelineDrained(t, h, a, b, c)
}

func TestSharedTimelineReportRequestValidation(t *testing.T) {
	source := &sharedTimelineTestSource{}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, source, source, source)
	project := strings.Repeat("a", 64)
	row := timelineRow{Position: PagePosition(project + "/" + reportTestStart + "/0")}
	token := projectTimelineReportRowID(row)
	if id, ok := projectTimelineReportProject(token); len(token) != 129 || !ok || id != project {
		t.Fatalf("maximum-length token did not round trip: %q", token)
	}
	for _, tc := range []struct {
		name, method, path, account, mediaType, body, message string
		status                                                int
	}{
		{"anonymous", "POST", projectTimelineReportPath, "", "", "", "unauthorized", 401},
		{"method", "PATCH", projectTimelineReportPath, "writer", "", "", "method not allowed", 405},
		{"escaped path", "POST", "/projects/timeline/%72eport", "lead", "", "", "404 page not found", 404},
		{"no selection", "POST", projectTimelineReportPath, "lead", reportFormType, reportTestForm().Encode(), "select at least one", 400},
		{"media type", "POST", projectTimelineReportPath, "lead", "text/plain", reportTestForm(token).Encode(), "URL-encoded", 415},
		{"too large", "POST", projectTimelineReportPath, "lead", reportFormType, strings.Repeat("x", timelineReportMaxBody+1), "report form too large", 413},
		{"unknown 64-byte project", "POST", projectTimelineReportPath, "lead", reportFormType, reportTestForm(token).Encode(), "forbidden", 403},
		{"project too long", "POST", projectTimelineReportPath, "lead", reportFormType, reportTestForm("a" + token).Encode(), "invalid selected row", 400},
		{"unqualified digest", "POST", projectTimelineReportPath, "lead", reportFormType, reportTestForm(timelineReportRowID(row.Position)).Encode(), "invalid selected row", 400},
		{"invalid digest", "POST", projectTimelineReportPath, "lead", reportFormType, reportTestForm("a/" + strings.Repeat("x", 64)).Encode(), "invalid selected row", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, strings.NewReader(tc.body))
			if tc.account != "" {
				req.SetBasicAuth(tc.account, "fixture")
			}
			req.Header.Set("Content-Type", tc.mediaType)
			out := httptest.NewRecorder()
			h.ServeHTTP(out, req)
			assertReportTestError(t, out, tc.status, tc.message)
			if tc.status == 405 && out.Header().Get("Allow") != http.MethodPost ||
				tc.status == 401 && out.Header().Get("WWW-Authenticate") == "" {
				t.Fatalf("missing response header: %v", out.Header())
			}
			assertSharedTimelineDrained(t, h, source)
		})
	}
	if source.opens.Load() != 0 {
		t.Fatal("invalid report requests opened a snapshot")
	}
	h.projects[project] = h.projects["a"]
	h.ids = []string{project}
	scope := ProjectScope(project)
	if err := h.policy.Activate(streampolicy.Revision{
		Number: 2, Streams: []streampolicy.StreamPolicy{{Scope: scope, RedactionVersion: "fixture"}},
		Grants: []streampolicy.Grant{{Principal: "lead", Scope: scope, Query: true, Export: true}},
	}); err != nil {
		t.Fatal(err)
	}
	source.append(0, "user=ana maximum project ID")
	form, tokens := sharedReportTestTokens(t, h, "lead", project)
	form["row"] = tokens
	out := sharedReportTestPost(t.Context(), h, "lead", form)
	if out.Code != 200 || !strings.Contains(out.Body.String(), "user=ana maximum project ID") {
		t.Fatalf("maximum-length project selection = %d %q", out.Code, out.Body)
	}
	assertSharedTimelineDrained(t, h, source)
}

func TestSharedTimelineReportRefusalAndPublication(t *testing.T) {
	for _, scenario := range []struct {
		name, diagnostic string
		status, maxBytes int
		work             uint64
	}{
		{"response cap", "query response capacity exhausted", 503, 1, 1 << 20},
		{"shared work", "query work budget exhausted", 503, 1 << 20, 20000},
		{"release failure", "query failed", 500, 1 << 20, 1 << 20},
		{"cancel", "request cancelled", 408, 1 << 20, 1 << 20},
		{"export revoked", "forbidden", 403, 1 << 20, 1 << 20},
		{"search revoked", "forbidden", 403, 1 << 20, 1 << 20},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			a, b, c := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
			a.append(1, "user=ana a selected")
			b.append(2, "user=ana b neighbor")
			limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
			h := newSharedTimelineTestHandler(t, limits, scenario.maxBytes, scenario.work, a, b, c)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch scenario.name {
			case "shared work":
				charge := func(_ context.Context, work *store.QueryWork) error { return work.Charge(10000) }
				a.beforeScan, b.beforeScan = charge, charge
			case "release failure":
				b.closeErr = errors.New("capture close failure")
			case "cancel":
				b.beforeScan = func(ctx context.Context, _ *store.QueryWork) error {
					cancel()
					return ctx.Err()
				}
			case "export revoked", "search revoked":
				b.beforeScan = func(context.Context, *store.QueryWork) error {
					scope := ProjectScope("a")
					return h.policy.Activate(streampolicy.Revision{
						Number: 2, Streams: []streampolicy.StreamPolicy{{Scope: scope, RedactionVersion: "fixture"}},
						Grants: []streampolicy.Grant{{Principal: "mixed", Scope: scope,
							Query: scenario.name != "search revoked", Export: scenario.name != "export revoked"}},
					})
				}
			}
			token := projectTimelineReportRowID(timelineRow{Position: "a/2026-01-02T00:00:01Z/0"})
			out := sharedReportTestPost(ctx, h, "mixed", reportTestForm(token))
			assertReportTestError(t, out, scenario.status, scenario.diagnostic)
			if strings.Contains(out.Body.String(), "user=ana") || b.opens.Load() != 1 {
				t.Fatalf("partial response or missing b scan: %q, opens %d", out.Body, b.opens.Load())
			}
			assertSharedTimelineDrained(t, h, a, b, c)
		})
	}
}

func TestSharedTimelineReportDeliveryHoldsAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
		a.append(0, "user=ana held snapshot")
		limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
		h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, c)
		form, tokens := sharedReportTestTokens(t, h, "mixed", "a")
		form["row"] = tokens

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		gate := newResourceTestGate(t)
		w := &resourceBodyWriter{ResponseRecorder: httptest.NewRecorder(), ctx: ctx, gate: gate}
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(w, sharedReportTestRequest(ctx, "mixed", form))
		}()
		<-gate.entered
		if w.Header().Get("Content-Disposition") == "" || h.timeline.resources.queries.response.used <= timelineWatchWindowBytes ||
			a.pinned() != 0 || b.pinned() != 0 {
			t.Error("delivery did not hold the owned window and attachment after releasing its captures")
		}
		busy := sharedTimelineTestGet(t, h, "/projects/a"+queryBounds, "mixed")
		assertQueryRejection(t, busy, 503, "query capacity exhausted")
		cancel()
		<-done
		assertSharedTimelineDrained(t, h, a, b, c)
		if retry := sharedReportTestPost(t.Context(), h, "mixed", form); retry.Code != 200 {
			t.Fatalf("retry = %d %s", retry.Code, retry.Body)
		}
		assertSharedTimelineDrained(t, h, a, b, c)
	})
}
