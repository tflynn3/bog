package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"html/template"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProjectBackupStatusTemplate(t *testing.T) {
	tmpl, err := template.ParseFS(browserAssets, "browser/project-backup-status.html")
	if err != nil {
		t.Fatal(err)
	}
	type verified struct {
		Name, RecoveryPoint, VerifiedAt string
		Rows                            uint64
	}
	type failure struct{ Name, FailedAt, Reason string }
	type snapshot struct {
		LatestVerified *verified
		LatestFailure  *failure
	}
	v := &verified{Name: "verified<&", Rows: 42, RecoveryPoint: "digest<&", VerifiedAt: "2026-01-02T03:04:05Z"}
	f := &failure{Name: "failed<&", FailedAt: "2026-01-02T04:05:06Z", Reason: "full <script>alert(&#39;x&#39;)</script>"}
	verifiedText := []string{"Latest verified recovery point", "verified&lt;&amp;", ">42</dd>", "digest&lt;&amp;", v.VerifiedAt, `aria-labelledby="latest-verified-heading"`}
	failureText := []string{"Latest failed backup", "failed&lt;&amp;", f.FailedAt, "full &lt;script&gt;alert(&amp;#39;x&amp;#39;)&lt;/script&gt;", `aria-labelledby="latest-failure-heading"`}
	for _, tc := range []struct {
		name         string
		data         snapshot
		want, absent []string
	}{
		{"empty", snapshot{}, nil, append(append([]string{}, verifiedText...), failureText...)},
		{"verified", snapshot{LatestVerified: v}, verifiedText, failureText},
		{"failure", snapshot{LatestFailure: f}, failureText, verifiedText},
		{"combined", snapshot{v, f}, append(append([]string{}, verifiedText...), failureText...), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := tmpl.ExecuteTemplate(&out, "projectBackupStatus", tc.data); err != nil {
				t.Fatal(err)
			}
			got := out.String()
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("missing %q in %s", want, got)
				}
			}
			for _, absent := range tc.absent {
				if strings.Contains(got, absent) {
					t.Errorf("unexpected %q in %s", absent, got)
				}
			}
			if tc.name == "empty" && got != "" {
				t.Errorf("empty snapshot rendered %q", got)
			}
			if strings.Contains(got, "<script>") {
				t.Errorf("unescaped content in %s", got)
			}
		})
	}
}

func TestProjectBackupStatusAccess(t *testing.T) {
	resources := NewProjectQueryResources(QueryResourceLimits{}, 1, func() {
		t.Error("unexpected uncertain append")
	})
	fixture, _ := newProjectTestHandler(t, resources, nil, nil, nil, nil)
	projects := fixture.(*projectHandler)
	digest := sha256.Sum256([]byte("fixture"))
	accounts := map[string]ProjectAccount{
		"reader":  {PasswordDigest: digest},
		"backup":  {PasswordDigest: digest, Backup: true},
		"monitor": {PasswordDigest: digest, Monitor: true},
	}
	statusCalls := 0
	status := func(context.Context) (InstallationStatus, error) {
		statusCalls++
		return InstallationStatus{WriteStatus: WriteReady}, nil
	}
	backup := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	h := NewProjectHandlerWithBackup(projects.policy, accounts, projects.projects, status,
		resources, DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget, backup)
	for _, tc := range []struct {
		name, method, path, account string
		code, calls                 int
		want                        string
	}{
		{"anonymous status", http.MethodGet, "/statusz", "", http.StatusUnauthorized, 0, ""},
		{"backup status", http.MethodGet, "/statusz", "backup", http.StatusForbidden, 0, ""},
		{"send and search status", http.MethodGet, "/statusz", "reader", http.StatusForbidden, 0, ""},
		{"monitor status", http.MethodGet, "/statusz", "monitor", http.StatusOK, 1, `"write_status":"ready"`},
		{"backup operation", http.MethodPost, "/backups", "backup", http.StatusNoContent, 0, ""},
		{"send and search home", http.MethodGet, "/", "reader", http.StatusOK, 0, `href="/projects/a/"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := statusCalls
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			if tc.account != "" {
				req.SetBasicAuth(tc.account, "fixture")
			}
			out := httptest.NewRecorder()
			h.ServeHTTP(out, req)
			body := out.Body.String()
			if out.Code != tc.code || statusCalls-before != tc.calls || !strings.Contains(body, tc.want) {
				t.Fatalf("response = %d %q, status calls = %d, want %d, %q and %d calls", out.Code, body, statusCalls-before, tc.code, tc.want, tc.calls)
			}
			if tc.path == "/" && (strings.Contains(body, `id="latest-verified-heading"`) || strings.Contains(body, `id="latest-failure-heading"`)) {
				t.Errorf("backup outcomes leaked to send and search account: %s", body)
			}
		})
	}
}
