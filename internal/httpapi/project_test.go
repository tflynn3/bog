package httpapi

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"bog/internal/store"
	"bog/internal/streampolicy"
)

func newProjectTestHandler(t *testing.T, resources *ProjectResources, a, b PageSource, writer appender, redactor streampolicy.Redactor) (http.Handler, *API) {
	t.Helper()
	policy := &streampolicy.Engine{}
	revision := streampolicy.Revision{Number: 1}
	for _, id := range []string{"a", "b"} {
		scope := ProjectScope(id)
		revision.Streams = append(revision.Streams, streampolicy.StreamPolicy{Scope: scope, RedactionVersion: "fixture", Redactor: redactor})
		revision.Grants = append(revision.Grants, streampolicy.Grant{Principal: "reader", Scope: scope, Query: true, Ingest: true})
	}
	if err := policy.Activate(revision); err != nil {
		t.Fatal(err)
	}
	projects := make(map[string]ProjectHandlers)
	for id, source := range map[string]PageSource{"a": a, "b": b} {
		api := NewWithPageSourceAndQueryResources(source, writer, DefaultQueryMaxResponseBytes, 1, 32768, QueryResourceLimits{}, resources)
		closeRetirementTestAPI(t, api)
		projects[id] = ProjectHandlers{API: api}
	}
	credentials := map[string][32]byte{"reader": sha256.Sum256([]byte("fixture"))}
	return NewProjectHandler(policy, credentials, projects), projects["a"].API
}

func projectQueryRequest(ctx context.Context, id, suffix string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/projects/"+id+queryBounds+suffix, nil).WithContext(ctx)
	req.SetBasicAuth("reader", "fixture")
	return req
}

func TestProjectWorkspacePassesScopeToBrowser(t *testing.T) {
	resources := NewProjectQueryResources(QueryResourceLimits{}, 1, func() { t.Error("unexpected uncertain append") })
	handler, _ := newProjectTestHandler(t, resources, nil, nil, nil, nil)
	handler.(*projectHandler).browser = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := projectCursorScopeFor(r.Context()); got != (projectCursorScope{account: "reader", project: "a"}) {
			t.Errorf("browser scope = %+v", got)
		}
		if r.URL.Path != "/" || r.URL.RawQuery != "view=history" {
			t.Errorf("browser URL = %s", r.URL)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	r := httptest.NewRequest(http.MethodGet, "/projects/a/?view=history", nil).WithContext(t.Context())
	r.SetBasicAuth("reader", "fixture")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent || r.URL.Path != "/projects/a/" {
		t.Fatalf("workspace dispatch = %d, original path = %q", w.Code, r.URL.Path)
	}
}

func TestProjectQueryAdmissionIsShared(t *testing.T) {
	for _, test := range []struct {
		name                  string
		concurrency           int
		response, scan, slots uint64
		pauseResponse         bool
		want                  string
	}{
		{"query concurrency", 1, 4096, 2 * fixtureScanBytes, 2, false, "query capacity exhausted"},
		{"scan bytes", 2, 4096, fixtureScanBytes, 2, false, ErrQueryScanCapacityExhausted.Error()},
		{"response bytes through delivery", 2, 64, 2 * fixtureScanBytes, 2, true, ErrQueryResponseCapacityExhausted.Error()},
	} {
		t.Run(test.name, func(t *testing.T) {
			limits := QueryResourceLimits{ResponseBytes: test.response, ScanBytes: test.scan, Captures: test.slots}
			resources := NewProjectQueryResources(limits, test.concurrency, func() { t.Error("unexpected uncertain append") })
			a, b := newResourcePageSource(), newResourcePageSource()
			handler, _ := newProjectTestHandler(t, resources, a, b, nil, nil)
			gate := newResourceTestGate(t)
			defer gate.unblock()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			outA := &resourceBodyWriter{ResponseRecorder: httptest.NewRecorder(), ctx: ctx}
			if test.pauseResponse {
				outA.gate = gate
			} else {
				ctx = context.WithValue(ctx, resourceScanGateKey{}, gate)
			}
			req := projectQueryRequest(ctx, "a", "&limit=1")
			done := make(chan struct{})
			go func() {
				defer close(done)
				handler.ServeHTTP(outA, req)
			}()
			waitForAdmission(t, gate.entered, test.name)
			outB := httptest.NewRecorder()
			handler.ServeHTTP(outB, projectQueryRequest(t.Context(), "b", "&limit=1"))
			assertQueryRejection(t, outB, 503, test.want)
			gate.unblock()
			waitForAdmission(t, done, "project a query")
			if outA.Code != http.StatusOK {
				t.Fatalf("project a = %d %q", outA.Code, outA.Body)
			}
			outB = httptest.NewRecorder()
			handler.ServeHTTP(outB, projectQueryRequest(t.Context(), "b", "&limit=1"))
			if outB.Code != http.StatusOK {
				t.Fatalf("project b after admission drains = %d %q", outB.Code, outB.Body)
			}
		})
	}
}

func TestProjectCaptureAdmissionReturnsAfterClose(t *testing.T) {
	limits := QueryResourceLimits{ResponseBytes: 4096, ScanBytes: fixtureScanBytes, Captures: 1}
	resources := NewProjectQueryResources(limits, 2, func() { t.Error("unexpected uncertain append") })
	a, b := newResourcePageSource(), newResourcePageSource()
	handler, api := newProjectTestHandler(t, resources, a, b, nil, nil)
	out := httptest.NewRecorder()
	handler.ServeHTTP(out, projectQueryRequest(t.Context(), "a", "&page=1&limit=1"))
	if out.Code != http.StatusOK || out.Header().Get("Bog-Next-Cursor") == "" || a.pinned() != 1 {
		t.Fatalf("opening page = %d %q %v", out.Code, out.Body, out.Header())
	}
	for _, suffix := range []string{"&page=1&limit=1", "&limit=1"} {
		out = httptest.NewRecorder()
		handler.ServeHTTP(out, projectQueryRequest(t.Context(), "b", suffix))
		assertQueryRejection(t, out, 503, ErrQueryCaptureCapacityExhausted.Error())
	}
	if b.calls.Load() != 0 {
		t.Fatal("capture refusal reached project b's source")
	}
	if err := api.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	out = httptest.NewRecorder()
	handler.ServeHTTP(out, projectQueryRequest(t.Context(), "b", "&page=1&limit=1"))
	if out.Code != http.StatusOK || a.pinned() != 0 || b.pinned() != 1 {
		t.Fatalf("project b could not take released admission: %d %q", out.Code, out.Body)
	}
}

type projectTestInvestigationSource struct {
	*testEventSource
	watch *watchTestSource
}

func (s projectTestInvestigationSource) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (TimelineWatchCapture, error) {
	return s.watch.OpenTimelineWatch(ctx, work)
}

func TestProjectInvestigationSharesCaptureAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		success    int
	}{
		{"events", testAuthenticationURL, http.StatusOK},
		{"timeline", "/timeline" + watchTestQuery, http.StatusOK},
		{"Watch", timelineWatchPath + watchTestQuery, http.StatusAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := QueryResourceLimits{ResponseBytes: 64 << 10, ScanBytes: 2048, Captures: 1}
			resources := NewProjectQueryResources(limits, 2, func() { t.Error("unexpected uncertain append") })
			a := newResourcePageSource()
			b := projectTestInvestigationSource{
				testEventSource: &testEventSource{scan: func(*store.QueryWork, func(EventRow) error) error { return nil }},
				watch:           &watchTestSource{},
			}
			handler, _ := newProjectTestHandler(t, resources, a, b, nil, nil)
			out := httptest.NewRecorder()
			handler.ServeHTTP(out, projectQueryRequest(t.Context(), "a", "&page=1&limit=1"))
			token := out.Header().Get("Bog-Next-Cursor")
			if out.Code != http.StatusOK || token == "" {
				t.Fatalf("opening query: %d %q", out.Code, out.Body)
			}
			request := func(method, path string) *httptest.ResponseRecorder {
				r := httptest.NewRequest(method, path, nil).WithContext(t.Context())
				r.SetBasicAuth("reader", "fixture")
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, r)
				return w
			}
			assertQueryRejection(t, request(http.MethodGet, "/projects/b"+tc.path), 503, ErrQueryCaptureCapacityExhausted.Error())
			if b.opened != 0 || b.watch.pinned() != 0 {
				t.Fatal("capture refusal reached the selected project source")
			}
			out = request(http.MethodDelete, "/projects/a/query?cursor="+token)
			if out.Code != http.StatusNoContent || a.pinned() != 0 {
				t.Fatalf("retiring raw capture: %d %q", out.Code, out.Body)
			}
			out = request(http.MethodGet, "/projects/b"+tc.path)
			if out.Code != tc.success {
				t.Fatalf("project b could not acquire the released capture: %d %q", out.Code, out.Body)
			}
		})
	}
}

type projectAppender func([]byte, []store.Row) error

func (f projectAppender) Append(b []byte, rows []store.Row) error {
	return f(b, rows)
}

func TestProjectIngestAdmissionIsShared(t *testing.T) {
	const batch = "{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"café\"}\n"
	for _, byBytes := range []bool{false, true} {
		name := "slots"
		if byBytes {
			name = "bytes"
		}
		t.Run(name, func(t *testing.T) {
			gate := newResourceTestGate(t)
			defer gate.unblock()
			redactor, err := streampolicy.NewLiteralRedactor(nil)
			if err != nil {
				t.Fatal(err)
			}
			resources := NewProjectQueryResources(QueryResourceLimits{}, 1, func() { t.Error("unexpected uncertain append") })
			if byBytes {
				resources.ingestBytes.limit = uint64(len(batch)+1) * 8
			} else {
				resources.ingestSlots = make(chan struct{}, 1)
			}
			writer := projectAppender(func(data []byte, rows []store.Row) error {
				if string(data) != batch || len(rows) != 1 || rows[0].Line != "café" {
					t.Error("append received different bytes or lines")
				}
				select {
				case <-gate.entered:
				default:
					gate.wait(t.Context())
				}
				return nil
			})
			handler, _ := newProjectTestHandler(t, resources, nil, nil, writer, redactor)
			request := func(id string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, "/projects/"+id+"/ingest", strings.NewReader(batch))
				req.SetBasicAuth("reader", "fixture")
				out := httptest.NewRecorder()
				handler.ServeHTTP(out, req)
				return out
			}
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() { done <- request("a") }()
			waitForAdmission(t, gate.entered, "project a append")
			assertQueryRejection(t, request("b"), 503, "busy")
			gate.unblock()
			if out := waitForAdmission(t, done, "project a ingest"); out.Code != http.StatusNoContent {
				t.Fatalf("project a ingest = %d %q", out.Code, out.Body)
			}
			if out := request("b"); out.Code != http.StatusNoContent {
				t.Fatalf("project b after ingest admission drains = %d %q", out.Code, out.Body)
			}
		})
	}
}

func TestProjectIngestPolicyFailureCannotAppend(t *testing.T) {
	redactor, err := streampolicy.NewLiteralRedactor([]streampolicy.Replacement{{Find: "secret", Replace: "changed"}})
	if err != nil {
		t.Fatal(err)
	}
	resources := NewProjectQueryResources(QueryResourceLimits{}, 1, func() { t.Error("unexpected uncertain append") })
	handler, _ := newProjectTestHandler(t, resources, nil, nil, projectAppender(func([]byte, []store.Row) error {
		t.Error("ingest with an unexpected transformation reached append")
		return nil
	}), redactor)
	req := httptest.NewRequest(http.MethodPost, "/projects/a/ingest", strings.NewReader(
		"{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"first\"}\n"+
			"{\"ts\":\"2026-01-02T00:00:02Z\",\"line\":\"secret\"}\n",
	))
	req.SetBasicAuth("reader", "fixture")
	out := httptest.NewRecorder()
	handler.ServeHTTP(out, req)
	assertQueryRejection(t, out, 503, "ingest policy unavailable")
}
