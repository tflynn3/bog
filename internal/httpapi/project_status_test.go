package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"bog/internal/streampolicy"
)

func TestInstallationStatusAccess(t *testing.T) {
	policy := &streampolicy.Engine{}
	redactor, err := streampolicy.NewLiteralRedactor(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := policy.Activate(streampolicy.Revision{
		Number: 1,
		Streams: []streampolicy.StreamPolicy{
			{Scope: ProjectScope("a"), RedactionVersion: "identity", Redactor: redactor},
			{Scope: ProjectScope("b"), RedactionVersion: "identity", Redactor: redactor},
		},
		Grants: []streampolicy.Grant{
			{Principal: "send", Scope: ProjectScope("a"), Ingest: true},
			{Principal: "read", Scope: ProjectScope("b"), Query: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("fixture"))
	accounts := map[string]ProjectAccount{
		"send": {PasswordDigest: digest},
		"read": {PasswordDigest: digest},
		"ops":  {PasswordDigest: digest, Monitor: true},
	}
	api := NewWithPageSource(nil, nil, DefaultQueryMaxResponseBytes, DefaultQueryConcurrency, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, api)
	projects := map[string]ProjectHandlers{"a": {API: api}, "b": {API: api}}
	const pausedPath = "/var/log/api.log"
	calls := 0
	requestCtx := t.Context()
	h := NewProjectHandlerWithStatus(policy, accounts, projects, func(ctx context.Context) (InstallationStatus, error) {
		calls++
		if ctx != requestCtx {
			t.Error("provider did not receive the request context")
		}
		return InstallationStatus{FileFollowErrors: []FileFollowError{
			{Project: "a", Path: pausedPath, Reason: "previous_file_missing", CommittedOffsetBytes: 38},
		}}, nil
	})
	for _, tc := range []struct {
		name, method, path, account, password string
		status, calls                         int
		allow, want, absent                   string
	}{
		{name: "health", method: "GET", path: "/healthz", status: 200},
		{name: "no credentials", method: "GET", path: "/statusz", status: 401},
		{name: "wrong password", method: "GET", path: "/statusz", account: "ops", password: "wrong", status: 401},
		{name: "unknown account", method: "GET", path: "/statusz", account: "unknown", password: "fixture", status: 401},
		{name: "send grant", method: "GET", path: "/statusz", account: "send", password: "fixture", status: 403},
		{name: "search grant", method: "GET", path: "/statusz", account: "read", password: "fixture", status: 403},
		{name: "denied before method", method: "POST", path: "/statusz", account: "read", password: "fixture", status: 403},
		{name: "authorized POST", method: "POST", path: "/statusz", account: "ops", password: "fixture", status: 405, allow: "GET"},
		{name: "authorized HEAD", method: "HEAD", path: "/statusz", account: "ops", password: "fixture", status: 405, allow: "GET"},
		{name: "encoded path", method: "GET", path: "/%73tatusz", account: "ops", password: "fixture", status: 404},
		{name: "trailing slash", method: "GET", path: "/statusz/", account: "ops", password: "fixture", status: 404},
		{name: "nested status", method: "GET", path: "/projects/b/statusz", account: "ops", password: "fixture", status: 404},
		{name: "monitor cannot search", method: "GET", path: "/projects/b/query", account: "ops", password: "fixture", status: 403},
		{name: "search methods", method: "POST", path: "/projects/b/query", account: "read", password: "fixture", status: 405, allow: "GET, DELETE"},
		{name: "sender home", method: "GET", path: "/", account: "send", password: "fixture", status: 200, want: "No projects available.", absent: "Installation status"},
		{name: "reader home", method: "GET", path: "/", account: "read", password: "fixture", status: 200, want: `href="/projects/b/"`, absent: "Installation status"},
		{name: "monitor home POST", method: "POST", path: "/", account: "ops", password: "fixture", status: 405, allow: "GET"},
		{name: "monitor home", method: "GET", path: "/", account: "ops", password: "fixture", status: 200, calls: 1, want: "Installation status", absent: `href="/projects/`},
		{name: "monitor status", method: "GET", path: "/statusz", account: "ops", password: "fixture", status: 200, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := calls
			req := httptest.NewRequestWithContext(requestCtx, tc.method, tc.path, nil)
			if tc.account != "" {
				req.SetBasicAuth(tc.account, tc.password)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.status || w.Header().Get("Allow") != tc.allow || calls-before != tc.calls {
				t.Fatalf("response = %d %v %q, provider calls = %d", w.Code, w.Header(), w.Body, calls-before)
			}
			challenge := w.Header().Get("WWW-Authenticate")
			if (w.Code == 401 && challenge != `Basic realm="Bog", charset="UTF-8"`) || (w.Code != 401 && challenge != "") {
				t.Errorf("authentication challenge = %q", challenge)
			}
			if !strings.Contains(w.Body.String(), tc.want) || tc.absent != "" && strings.Contains(w.Body.String(), tc.absent) {
				t.Errorf("body = %s, want %q and no %q", w.Body, tc.want, tc.absent)
			}
			if tc.path == "/" && strings.Contains(w.Body.String(), `href="/projects/a/"`) {
				t.Errorf("unexpected project a in %s", w.Body)
			}
			if tc.path == "/statusz" && w.Code == http.StatusOK {
				assertFileFollowErrorsJSON(t, w.Body.Bytes(), `[{"project":"a","path":"/var/log/api.log","reason":"previous_file_missing","committed_offset_bytes":38}]`)
			} else if strings.Contains(w.Body.String(), pausedPath) {
				t.Errorf("unexpected paused file in %s", w.Body)
			}
		})
	}
}

func TestInstallationStatusViews(t *testing.T) {
	for _, tc := range []struct {
		name, write, raw, events, available, rss string
		snapshot                                 InstallationStatus
	}{
		{
			name: "ready", write: "Ready", raw: "Ready", events: "Ready", available: "8192", rss: "65536",
			snapshot: InstallationStatus{
				WriteStatus: WriteReady, RawSearchStatus: RawSearchReady, EventSearchStatus: EventSearchReady,
				FilesystemAvailableBytes: new(uint64(8192)), ResidentMemoryBytes: new(uint64(65536)), ResidentMemoryBudgetBytes: 268435456,
				ProjectLimits: map[string]ProjectLimits{
					"a": {Writes: ProjectWriteStatus{Limit: new(1), InFlight: 1, AtLimit: true, Refused: 3}},
					"b": {Writes: ProjectWriteStatus{}},
				},
			},
		},
		{
			name: "full and partial", write: "Disk full. Free space to resume writes.", raw: "Ready",
			events: "Available in some projects", available: "0", rss: "65536",
			snapshot: InstallationStatus{
				WriteStatus: WriteDiskFull, RawSearchStatus: RawSearchReady, EventSearchStatus: EventSearchPartial,
				FilesystemAvailableBytes: new(uint64(0)), ResidentMemoryBytes: new(uint64(65536)), ResidentMemoryBudgetBytes: 268435456,
			},
		},
		{
			name: "missing measurements", write: "Not ready", raw: "Ready", events: "Event index recovering",
			available: "Unavailable", rss: "Unavailable",
			snapshot: InstallationStatus{
				WriteStatus: WriteNotReady, RawSearchStatus: RawSearchReady, EventSearchStatus: EventSearchRecovering,
				ResidentMemoryBudgetBytes: 268435456,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := installationTestHandler(func(context.Context) (InstallationStatus, error) { return tc.snapshot, nil })
			out := installationTestGET(t, h, "/statusz", "application/json", http.StatusOK)
			assertFileFollowErrorsJSON(t, out.Body.Bytes(), `[]`)
			want := tc.snapshot
			want.FileFollowErrors = []FileFollowError{}
			var got InstallationStatus
			if err := json.Unmarshal(out.Body.Bytes(), &got); err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("status JSON = %s, decode error = %v, want %+v", out.Body, err, want)
			}
			if tc.snapshot.FilesystemAvailableBytes == nil &&
				(!strings.Contains(out.Body.String(), `"filesystem_available_bytes":null`) || !strings.Contains(out.Body.String(), `"resident_memory_bytes":null`)) {
				t.Errorf("missing explicit null measurements: %s", out.Body)
			}
			out = installationTestGET(t, h, "/", "text/html", http.StatusOK)
			for _, field := range []struct{ label, id, value string }{
				{"Writes", "write-status", tc.write},
				{"Raw search", "raw-search-status", tc.raw},
				{"OCSF search", "event-search-status", tc.events},
				{"Filesystem available (bytes)", "filesystem-available-bytes", tc.available},
				{"Resident memory (bytes)", "resident-memory-bytes", tc.rss},
				{"Resident memory budget (bytes)", "resident-memory-budget-bytes", "268435456"},
			} {
				attrs := `id="` + field.id + `"`
				if field.id == "write-status" && tc.snapshot.WriteStatus == WriteDiskFull {
					attrs += ` data-warning=""`
				}
				want := "<dt>" + field.label + "</dt><dd " + attrs + ">" + field.value + "</dd>"
				if !strings.Contains(out.Body.String(), want) {
					t.Errorf("missing %q in %s", want, out.Body)
				}
			}
		})
	}
	h := installationTestHandler(func(context.Context) (InstallationStatus, error) {
		return InstallationStatus{}, errors.New("private probe detail")
	})
	for _, path := range []string{"/", "/statusz"} {
		out := installationTestGET(t, h, path, "text/plain", http.StatusServiceUnavailable)
		if out.Body.String() != "installation status unavailable\n" {
			t.Errorf("%s failed snapshot body = %q", path, out.Body)
		}
	}
}

func installationTestHandler(provider InstallationStatusProvider) http.Handler {
	accounts := map[string]ProjectAccount{"ops": {PasswordDigest: sha256.Sum256([]byte("ops")), Monitor: true}}
	return NewProjectHandlerWithStatus(nil, accounts, nil, provider)
}

func installationTestGET(t *testing.T, h http.Handler, path, contentType string, code int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	req.SetBasicAuth("ops", "ops")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	mediaType, _, err := mime.ParseMediaType(w.Header().Get("Content-Type"))
	if err != nil || mediaType != contentType || w.Code != code || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%s response = %d %v %s", path, w.Code, w.Header(), w.Body)
	}
	return w
}
