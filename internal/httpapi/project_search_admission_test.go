package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"bog/internal/store"
)

type searchTestGate struct {
	inFlight  int
	refused   int
	onAcquire func()
}

func (g *searchTestGate) TryAcquire() bool {
	if g.inFlight == 1 {
		g.refused++
		return false
	}
	g.inFlight++
	if g.onAcquire != nil {
		g.onAcquire()
	}
	return true
}

func (g *searchTestGate) Release() { g.inFlight-- }

func setSearchTestGate(h *projectHandler, id string, gate *searchTestGate) {
	project := h.projects[id]
	project.SearchAdmission = gate
	h.projects[id] = project
}

func assertProjectSearchRefusal(t *testing.T, out *httptest.ResponseRecorder) {
	t.Helper()
	if out.Code != http.StatusTooManyRequests ||
		out.Header().Get("Content-Type") != "application/problem+json" ||
		len(out.Header().Values("Bog-Next-Cursor")) != 0 ||
		out.Body.String() != "{\"type\":\"about:blank\",\"status\":429,\"detail\":\"Project search limit reached.\"}\n" {
		t.Fatalf("search refusal = %d %v %q", out.Code, out.Header(), out.Body)
	}
}

func TestCombinedProjectSearchAdmission(t *testing.T) {
	a, b, c := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
	a.append(1, "user=ana source=a")
	b.append(2, "user=ana source=b")
	c.append(3, "user=ana source=c")
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, c)
	form, tokens := sharedReportTestTokens(t, h, "analyst", "a", "b")
	// Analyst can export only a and b, but the report must also scan c.
	form["row"] = tokens[:1]

	var acquisitionOrder []string
	gates := make(map[string]*searchTestGate)
	for _, id := range []string{"a", "b", "c"} {
		gate := &searchTestGate{onAcquire: func() { acquisitionOrder = append(acquisitionOrder, id) }}
		gates[id] = gate
		setSearchTestGate(h, id, gate)
	}
	opens := func() int32 { return a.opens.Load() + b.opens.Load() + c.opens.Load() }
	path := projectTimelinePath + "?" + reportTestForm().Encode()
	for _, test := range []struct {
		name, held string
		request    func() *httptest.ResponseRecorder
		order      []string
	}{
		{"timeline", "b", func() *httptest.ResponseRecorder {
			return sharedTimelineTestGet(t, h, path, "reader")
		}, []string{"a"}},
		{"report includes search-only projects", "c", func() *httptest.ResponseRecorder {
			return sharedReportTestPost(t.Context(), h, "analyst", form)
		}, []string{"a", "b"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := opens()
			held := gates[test.held]
			held.inFlight = 1
			defer held.Release()
			acquisitionOrder = nil
			assertProjectSearchRefusal(t, test.request())
			if opens() != before || !slices.Equal(acquisitionOrder, test.order) {
				t.Fatalf("refused request opened %d captures and acquired %v, want zero opens and %v", opens()-before, acquisitionOrder, test.order)
			}
			for id, gate := range gates {
				if gate == held {
					if gate.inFlight != 1 || gate.refused != 1 {
						t.Errorf("refusing project %s: %+v", id, gate)
					}
				} else if gate.inFlight != 0 {
					t.Errorf("project %s still holds a slot: %+v", id, gate)
				}
			}
			assertSharedTimelineDrained(t, h, a, b, c)
		})
	}
	if gates["a"].refused != 0 || gates["b"].refused != 1 || gates["c"].refused != 1 {
		t.Fatal("counted a refusal against a project that admitted the request")
	}
	a.beforeScan = func(context.Context, *store.QueryWork) error {
		for id, gate := range gates {
			if gate.inFlight != 1 {
				t.Errorf("first scan started without project %s's slot", id)
			}
		}
		return nil
	}
	if out := sharedReportTestPost(t.Context(), h, "analyst", form); out.Code != http.StatusOK {
		t.Fatalf("report after rollback = %d %s", out.Code, out.Body)
	}
	for id, gate := range gates {
		if gate.inFlight != 0 {
			t.Errorf("project %s still holds a slot after report: %+v", id, gate)
		}
	}
	assertSharedTimelineDrained(t, h, a, b, c)
}

func TestProjectSearchAdmissionCancellationRollsBack(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, b := &searchTestGate{onAcquire: cancel}, &searchTestGate{}
	out := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if _, ok := admitProjectSearch(out, r, a, b); ok {
		t.Fatal("admitted a canceled request")
	}
	assertQueryRejection(t, out, http.StatusRequestTimeout, "request cancelled")
	if a.inFlight != 0 || b.inFlight != 0 || a.refused != 0 || b.refused != 0 {
		t.Fatalf("canceled request left charges: a=%+v b=%+v", a, b)
	}
}

func TestProjectSearchAdmissionCursorAndRetirement(t *testing.T) {
	limits := QueryResourceLimits{ResponseBytes: 4096, ScanBytes: 1 << 20, Captures: 1}
	resources := NewProjectQueryResources(limits, 2, func() { t.Error("unexpected uncertain append") })
	source := captureFixtureSource()
	handler, _ := newProjectTestHandler(t, resources, source, captureFixtureSource(), nil, nil)
	gate := &searchTestGate{}
	setSearchTestGate(handler.(*projectHandler), "a", gate)
	request := func(method, query string) *httptest.ResponseRecorder {
		t.Helper()
		out := httptest.NewRecorder()
		req := projectQueryRequest(t.Context(), "a", query)
		req.Method = method
		handler.ServeHTTP(out, req)
		return out
	}

	first := request(http.MethodGet, "&page=1&limit=1")
	cursor := first.Header().Get("Bog-Next-Cursor")
	if first.Code != http.StatusOK || cursor == "" || gate.inFlight != 0 {
		t.Fatalf("cursor opening = %d %v %s, gate = %+v", first.Code, first.Header(), first.Body, gate)
	}
	carry := "&cursor=" + cursor
	gate.inFlight = 1
	assertProjectSearchRefusal(t, request(http.MethodGet, carry))
	gate.Release()
	if out := request(http.MethodGet, carry); out.Code != http.StatusOK || !strings.Contains(out.Body.String(), "second") {
		t.Fatalf("continuation after refusal = %d %q", out.Code, out.Body)
	}
	gate.inFlight = 1
	// Also exhaust the installation-wide pool. DELETE must still retire the capture.
	for range cap(resources.querySlots) {
		resources.querySlots <- struct{}{}
	}
	assertQueryRejection(t, request(http.MethodGet, carry), http.StatusServiceUnavailable, "query capacity exhausted")
	if out := request(http.MethodDelete, carry); out.Code != http.StatusNoContent {
		t.Fatalf("retirement under saturation = %d %q", out.Code, out.Body)
	}
	for range cap(resources.querySlots) {
		<-resources.querySlots
	}
	gate.Release()
	assertQueryRejection(t, request(http.MethodGet, carry), http.StatusGone, "query capture expired")
	if gate.inFlight != 0 || gate.refused != 1 || source.releases.Load() != 1 {
		t.Fatalf("retirement accounting = %+v, capture releases = %d", gate, source.releases.Load())
	}
}

func TestScopedTimelineSearchAdmission(t *testing.T) {
	source := &sharedTimelineTestSource{}
	source.append(1, "request_id=r-7 fixture")
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, source, source, source)
	gate := &searchTestGate{}
	setSearchTestGate(h, "a", gate)
	const prefix = "/projects/a"
	const timeline = prefix + "/timeline" + watchTestQuery
	open := sharedTimelineTestGet(t, h, timeline, "lead")
	token := open.Header().Get(timelineWatchToken)
	if open.Code != http.StatusOK || token == "" || gate.inFlight != 0 {
		t.Fatalf("Watch opening = %d %v %s, gate = %+v", open.Code, open.Header(), open.Body, gate)
	}

	gate.inFlight = 1
	defer gate.Release()
	opens := source.opens.Load()
	assertProjectSearchRefusal(t, sharedTimelineTestGet(t, h, timeline, "lead"))
	assertProjectSearchRefusal(t, sharedTimelineTestGet(t, h, prefix+"/export"+strings.TrimPrefix(queryBounds, "/query"), "lead"))
	report := reportTestRequest(t.Context(), reportTestForm(strings.Repeat("a", 64)))
	report.URL.Path = prefix + report.URL.Path
	report.SetBasicAuth("lead", "fixture")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, report)
	assertProjectSearchRefusal(t, out)
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		r := sharedTimelineTestRequest(t.Context(), method, prefix+timelineWatchPath+watchTestQuery, "lead")
		r.Header.Set(timelineWatchToken, token)
		r.Header.Set(timelineWatchRevision, "0")
		out := httptest.NewRecorder()
		h.ServeHTTP(out, r)
		if method == http.MethodGet {
			assertProjectSearchRefusal(t, out)
		} else if out.Code != http.StatusNoContent {
			t.Fatalf("Watch retirement = %d %q", out.Code, out.Body)
		}
	}
	if out := sharedTimelineTestGet(t, h, prefix+"/timeline", "lead"); out.Code != http.StatusOK {
		t.Fatalf("timeline form during saturation = %d %q", out.Code, out.Body)
	}
	if gate.inFlight != 1 || gate.refused != 4 || source.opens.Load() != opens {
		t.Fatalf("scoped search accounting = %+v, new captures = %d", gate, source.opens.Load()-opens)
	}
	assertSharedTimelineDrained(t, h, source)
}
