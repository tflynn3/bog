package httpapi

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"bog/internal/ingest"
	"bog/internal/streampolicy"
)

const mappingTestRule = `{"class_uid":3002,"pattern":"^login user=(?P<user>[a-z]+)$","fields":{"user.name":"${user}","status_id":1}}`
const mappingTestDocument = "{\n" + `  "mappings": [` + mappingTestRule + "]\n}\n"

type mappingTestController struct {
	start  func(context.Context, MappingCandidate) error
	status func(context.Context) (MappingStatus, error)
}

func (c mappingTestController) StartMappingBuild(ctx context.Context, candidate MappingCandidate) error {
	return c.start(ctx, candidate)
}

func (c mappingTestController) MappingStatus(ctx context.Context) (MappingStatus, error) {
	return c.status(ctx)
}

func newMappingTestHandler(t *testing.T, controller MappingController, routes http.Handler) http.Handler {
	t.Helper()
	a, b := ProjectScope("a"), ProjectScope("b")
	policy := &streampolicy.Engine{}
	if err := policy.Activate(streampolicy.Revision{
		Number:  1,
		Streams: []streampolicy.StreamPolicy{{Scope: a}, {Scope: b}},
		Grants: []streampolicy.Grant{
			{Principal: "operator", Scope: a, Query: true, ManageMappings: true},
			{Principal: "operator", Scope: b, Query: true},
			{Principal: "reader", Scope: a, Query: true},
			{Principal: "reader", Scope: b, ManageMappings: true},
			{Principal: "manager", Scope: a, ManageMappings: true},
			{Principal: "unrelated", Scope: a, Ingest: true, Export: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	credentials := make(map[string][32]byte)
	for _, principal := range []string{"operator", "reader", "manager", "unrelated"} {
		credentials[principal] = sha256.Sum256([]byte("fixture"))
	}
	return NewProjectHandler(policy, credentials, map[string]ProjectHandlers{
		"a": {API: &API{routes: routes}, MappingController: controller},
		"b": {API: &API{routes: routes}},
	})
}

func mappingTestRequest(t *testing.T, handler http.Handler, principal, method, path string, body io.Reader) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, body)
	if principal != "" {
		req.SetBasicAuth(principal, "fixture")
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func TestProjectMappingControlRoutes(t *testing.T) {
	mux := http.NewServeMux()
	previewCalls := 0
	mux.HandleFunc(projectMappingPreviewPath, func(w http.ResponseWriter, r *http.Request) {
		previewCalls++
		want := projectCursorScope{account: "reader", project: "a"}
		if got := projectCursorScopeFor(r.Context()); got != want {
			t.Errorf("preview scope = %+v, want %+v", got, want)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != mappingTestDocument || r.URL.RawQuery != "limit=5" ||
			r.RequestURI != "/projects/a/ocsf-mappings/preview?limit=5" {
			t.Errorf("preview dispatch = %s %q, body length %d, error %v", r.URL, r.RequestURI, len(body), err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := newMappingTestHandler(t, nil, mux)
	for _, tc := range []struct {
		name, principal, method, path string
		status                        int
		allow                         string
	}{
		{"authenticate first", "", "PUT", "/projects/a/ocsf-mappings", 401, ""},
		{"search alone", "reader", "PUT", "/projects/a/ocsf-mappings", 403, ""},
		{"management alone", "manager", "PUT", "/projects/a/ocsf-mappings", 403, ""},
		{"other grants", "unrelated", "PUT", "/projects/a/ocsf-mappings", 403, ""},
		{"other project", "operator", "PUT", "/projects/b/ocsf-mappings", 403, ""},
		{"missing project", "operator", "PUT", "/projects/missing/ocsf-mappings", 403, ""},
		{"status search alone", "reader", "GET", "/projects/a/ocsf-mappings/status", 403, ""},
		{"status management alone", "manager", "GET", "/projects/a/ocsf-mappings/status", 403, ""},
		{"status wrong method with no grant", "reader", "PUT", "/projects/a/ocsf-mappings/status", 403, ""},
		{"preview management alone", "manager", "POST", "/projects/a/ocsf-mappings/preview", 403, ""},
		{"preview other project", "reader", "POST", "/projects/b/ocsf-mappings/preview", 403, ""},
		{"preview wrong method with no grant", "manager", "GET", "/projects/a/ocsf-mappings/preview", 403, ""},
		{"apply wrong method", "operator", "POST", "/projects/a/ocsf-mappings", 405, "PUT"},
		{"status wrong method", "operator", "HEAD", "/projects/a/ocsf-mappings/status", 405, "GET"},
		{"preview wrong method", "reader", "PUT", "/projects/a/ocsf-mappings/preview", 405, "POST"},
		{"escaped project", "operator", "PUT", "/projects/%61/ocsf-mappings", 404, ""},
		{"escaped suffix", "operator", "GET", "/projects/a/ocsf-mappings/%73tatus", 404, ""},
		{"trailing slash", "operator", "PUT", "/projects/a/ocsf-mappings/", 404, ""},
		{"standalone path", "operator", "POST", "/ocsf-mappings/preview", 404, ""},
		{"preview needs only search", "reader", "POST", "/projects/a/ocsf-mappings/preview?limit=5", 204, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.NewReader(mappingTestDocument)
			w := mappingTestRequest(t, handler, tc.principal, tc.method, tc.path, body)
			if w.Code != tc.status || w.Header().Get("Allow") != tc.allow {
				t.Fatalf("response = %d %q, Allow %q, want %d, %q", w.Code, w.Body, w.Header().Get("Allow"), tc.status, tc.allow)
			}
			if tc.status >= 400 && body.Len() != len(mappingTestDocument) {
				t.Fatal("rejection read the request body")
			}
			if tc.status == http.StatusForbidden && w.Body.String() != "forbidden\n" {
				t.Fatalf("denial disclosed project details: %q", w.Body)
			}
		})
	}
	if previewCalls != 1 {
		t.Fatalf("preview called %d times, want 1", previewCalls)
	}
}

func TestProjectMappingBuildValidationAndStatus(t *testing.T) {
	const path = "/projects/a/ocsf-mappings"
	var calls int
	var active *ingest.EventProjector
	var pending MappingCandidate
	state := MappingReady
	controller := mappingTestController{
		start: func(_ context.Context, candidate MappingCandidate) error {
			calls++
			if state == MappingBuilding {
				return fmt.Errorf("private cause: %w", ErrMappingBuildBusy)
			}
			pending = candidate
			state = MappingBuilding
			return nil
		},
		status: func(context.Context) (MappingStatus, error) {
			return MappingStatus{State: state}, nil
		},
	}
	handler := newMappingTestHandler(t, controller, nil)
	request := func(method, suffix string, body io.Reader) *httptest.ResponseRecorder {
		t.Helper()
		return mappingTestRequest(t, handler, "operator", method, path+suffix, body)
	}
	status := func(want string) {
		t.Helper()
		w := request(http.MethodGet, "/status", nil)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json" ||
			w.Header().Get("Cache-Control") != "no-store" || w.Body.String() != fmt.Sprintf("{\"state\":%q}\n", want) {
			t.Fatalf("status = %d %q %v, want %q", w.Code, w.Body, w.Header(), want)
		}
	}

	status("ready")
	w := request(http.MethodPut, "", strings.NewReader(mappingTestDocument))
	if w.Code != http.StatusAccepted || calls != 1 || string(pending.JSON) != mappingTestDocument || pending.Projector == nil {
		t.Fatalf("valid apply = %d %q, starts = %d, candidate = %+v", w.Code, w.Body, calls, pending)
	}
	event, ok := pending.Projector.Project("login user=ana")
	if !ok || event.ClassUID != 3002 || event.Status != 1 {
		t.Fatalf("candidate projector = %+v, matched %t", event, ok)
	}
	status("building")
	w = request(http.MethodPut, "", strings.NewReader(`{"mappings":[]}`))
	if w.Code != http.StatusConflict || w.Body.String() != "mapping build already in progress\n" || calls != 2 || string(pending.JSON) != mappingTestDocument {
		t.Fatalf("concurrent apply = %d %q, starts = %d", w.Code, w.Body, calls)
	}
	active, pending, state = pending.Projector, MappingCandidate{}, MappingReady
	status("ready")
	for _, tc := range []struct {
		name string
		body io.Reader
	}{
		{"empty", strings.NewReader("")},
		{"missing array", strings.NewReader(`{}`)},
		{"trailing data", strings.NewReader(mappingTestDocument + "{}")},
		{"duplicate field", strings.NewReader(`{"mappings":[],"mappings":[]}`)},
		{"invalid later rule", strings.NewReader(`{"mappings":[` + mappingTestRule + "," +
			strings.Replace(mappingTestRule, `"status_id":1`, `"status_id":9`, 1) + "]}")},
		{"oversized", strings.NewReader(mappingTestDocument + strings.Repeat(" ", ingest.MaxMappingBytes))},
		{"body read failure", iotest.ErrReader(errors.New("private cause"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := request(http.MethodPut, "", tc.body)
			if w.Code != http.StatusBadRequest || w.Body.String() != "invalid OCSF mappings\n" || calls != 2 {
				t.Fatalf("invalid apply = %d %q, starts = %d", w.Code, w.Body, calls)
			}
			status("ready")
			got, ok := active.Project("login user=ana")
			if !ok || got.Status != 1 {
				t.Fatalf("active projector = %+v, matched %t", got, ok)
			}
		})
	}
}

func TestProjectMappingControlErrors(t *testing.T) {
	const path = "/projects/a/ocsf-mappings"
	for _, tc := range []struct {
		name       string
		controller MappingController
		status     int
		body       string
	}{
		{"no controller", nil, 503, "mapping controller unavailable\n"},
		{"unavailable", mappingErrorController(fmt.Errorf("private path: %w", ErrMappingUnavailable)), 503, "mapping controller unavailable\n"},
		{"unexpected failure", mappingErrorController(errors.New("private path")), 500, "mapping control failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := newMappingTestHandler(t, tc.controller, nil)
			apply := mappingTestRequest(t, handler, "operator", http.MethodPut, path, strings.NewReader(mappingTestDocument))
			status := mappingTestRequest(t, handler, "operator", http.MethodGet, path+"/status", nil)
			for name, w := range map[string]*httptest.ResponseRecorder{"apply": apply, "status": status} {
				if w.Code != tc.status || w.Body.String() != tc.body {
					t.Errorf("%s = %d %q, want %d %q", name, w.Code, w.Body, tc.status, tc.body)
				}
			}
		})
	}
}

func mappingErrorController(err error) MappingController {
	return mappingTestController{
		start:  func(context.Context, MappingCandidate) error { return err },
		status: func(context.Context) (MappingStatus, error) { return MappingStatus{}, err },
	}
}
