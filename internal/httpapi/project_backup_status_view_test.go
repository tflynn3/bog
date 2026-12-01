package httpapi

import (
	"bytes"
	"html/template"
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
