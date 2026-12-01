package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"html"
	"html/template"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestProjectBackupStatusTemplate(t *testing.T) {
	tmpl, err := template.New("backup").Funcs(template.FuncMap{"backupTime": formatBackupTime}).ParseFS(browserAssets, "browser/project-backup-status.html")
	if err != nil {
		t.Fatal(err)
	}
	type snapshot struct {
		LatestVerified *VerifiedBackupStatus
		LatestFailure  *FailedBackupStatus
	}
	v := &VerifiedBackupStatus{Name: "verified<&", Rows: 42, RecoveryPoint: "digest<&", VerifiedAt: time.Date(2026, 1, 2, 4, 4, 5, 123456789, time.FixedZone("offset", 3600))}
	f := &FailedBackupStatus{Name: "failed<&", FailedAt: time.Date(2026, 1, 2, 4, 5, 6, 987654321, time.UTC), Reason: "full <script>alert(&#39;x&#39;)</script>"}
	verifiedText := []string{"Latest verified recovery point", "verified&lt;&amp;", ">42</dd>", "digest&lt;&amp;", "2026-01-02T03:04:05.123456789Z", `aria-labelledby="latest-verified-heading"`}
	failureText := []string{"Latest failed backup", "failed&lt;&amp;", "2026-01-02T04:05:06.987654321Z", "full &lt;script&gt;alert(&amp;#39;x&amp;#39;)&lt;/script&gt;", `aria-labelledby="latest-failure-heading"`}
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
	verifiedAt := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	failedAt := time.Date(2026, 1, 2, 3, 5, 5, 987654321, time.UTC)
	schedule := &BackupScheduleStatus{
		LatestVerified: &VerifiedBackupStatus{
			Name: "scheduled-good", Rows: 42, RecoveryPoint: strings.Repeat("a", 64), VerifiedAt: verifiedAt,
		},
		LatestFailure: &FailedBackupStatus{
			Name: "scheduled-full", FailedAt: failedAt, Reason: "Backup destination is full",
		},
	}
	homeOutcomes := []string{
		`id="latest-verified-heading"`, schedule.LatestVerified.Name, ">42</dd>", schedule.LatestVerified.RecoveryPoint,
		`id="latest-failure-heading"`, schedule.LatestFailure.Name, schedule.LatestFailure.Reason,
	}
	statusCalls := 0
	status := func(context.Context) (InstallationStatus, error) {
		statusCalls++
		return InstallationStatus{WriteStatus: WriteReady, BackupSchedule: schedule}, nil
	}
	backup := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	h := NewProjectHandlerWithBackup(projects.policy, accounts, projects.projects, status,
		resources, DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget, backup)
	statusRequest := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/statusz", nil)
	statusRequest.SetBasicAuth("monitor", "fixture")
	statusResponse := httptest.NewRecorder()
	h.ServeHTTP(statusResponse, statusRequest)
	if statusResponse.Code != http.StatusOK {
		t.Fatalf("monitor status = %d: %s", statusResponse.Code, statusResponse.Body)
	}
	var timestamps struct {
		BackupSchedule struct {
			LatestVerified struct {
				VerifiedAt string `json:"verified_at"`
			} `json:"latest_verified"`
			LatestFailure struct {
				FailedAt string `json:"failed_at"`
			} `json:"latest_failure"`
		} `json:"backup_schedule"`
	}
	if err := json.Unmarshal(statusResponse.Body.Bytes(), &timestamps); err != nil {
		t.Fatal(err)
	}
	if timestamps.BackupSchedule.LatestVerified.VerifiedAt == "" || timestamps.BackupSchedule.LatestFailure.FailedAt == "" {
		t.Fatal("missing timestamps in status response")
	}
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
		{"backup home", http.MethodGet, "/", "backup", http.StatusOK, 0, "No projects available."},
		{"monitor home", http.MethodGet, "/", "monitor", http.StatusOK, 1, `id="installation-status"`},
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
			if tc.path == "/" {
				body := html.UnescapeString(body)
				for _, outcome := range homeOutcomes {
					if strings.Contains(body, outcome) != (tc.account == "monitor") {
						t.Errorf("unexpected visibility of %q for %s", outcome, tc.account)
					}
				}
				if tc.account == "monitor" {
					for heading, timestamp := range map[string]string{
						"latest-verified-heading": timestamps.BackupSchedule.LatestVerified.VerifiedAt,
						"latest-failure-heading":  timestamps.BackupSchedule.LatestFailure.FailedAt,
					} {
						start := strings.Index(body, `<section aria-labelledby="`+heading+`">`)
						if start < 0 {
							t.Errorf("missing section %s", heading)
							continue
						}
						end := strings.Index(body[start:], "</section>")
						if end < 0 || !strings.Contains(body[start:start+end], ">"+timestamp+"</dd>") {
							t.Errorf("section %s does not display status timestamp %q", heading, timestamp)
						}
					}
				}
			}
			if tc.path == "/statusz" && tc.account == "monitor" {
				var got InstallationStatus
				if err := json.Unmarshal(out.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got.BackupSchedule, schedule) {
					t.Errorf("status did not round-trip both outcomes: %s", body)
				}
			}
		})
	}
}
