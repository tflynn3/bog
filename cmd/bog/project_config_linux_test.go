//go:build linux

package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"bog/internal/store"
)

const validProjectFixture = `{"projects":["a","b"],"accounts":{
	"svc":{"password":"fixture-secret","grants":{"a":["send"]}},
	"ops":{"password":"fixture-ops","grants":{"b":["send"]}},
	"monitor":{"password":"fixture-monitor","monitor":true,"grants":{}},
	"reader":{"password":"fixture-reader","grants":{"a":["search"],"b":["search"]}},
	"other":{"password":"fixture-other","grants":{"a":["search"]}},
	"exporter":{"password":"fixture-export","grants":{"a":["export"]}}
}}`

func writeProjectFixture(t *testing.T, data string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "projects.json")
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestProjectSearchConcurrencyConfig(t *testing.T) {
	for _, tc := range []struct {
		name, fields  string
		global, limit int
		invalid       bool
	}{
		{"omitted", "", 1, 0, false},
		{"one below two", `"search_concurrency": 1`, 2, 1, false},
		{"63 below 64", `"search_concurrency":63`, 64, 63, false},
		{"63 below connection ceiling", `"search_concurrency":63`, 100, 63, false},
		{"global has no spare slot", `"search_concurrency":1`, 1, 0, true},
		{"equal to global", `"search_concurrency":2`, 2, 0, true},
		{"exceeds global", `"search_concurrency":3`, 2, 0, true},
		{"equal to connection ceiling", `"search_concurrency":64`, 100, 0, true},
		{"exceeds connection ceiling", `"search_concurrency":65`, 100, 0, true},
		{"zero", `"search_concurrency":0`, 2, 0, true},
		{"negative", `"search_concurrency":-1`, 2, 0, true},
		{"null", `"search_concurrency":null`, 2, 0, true},
		{"decimal", `"search_concurrency":1.0`, 2, 0, true},
		{"fraction", `"search_concurrency":1.5`, 2, 0, true},
		{"exponent", `"search_concurrency":1e0`, 2, 0, true},
		{"string", `"search_concurrency":"1"`, 2, 0, true},
		{"boolean", `"search_concurrency":true`, 2, 0, true},
		{"object", `"search_concurrency":{}`, 2, 0, true},
		{"array", `"search_concurrency":[1]`, 2, 0, true},
		{"leading zero", `"search_concurrency":01`, 2, 0, true},
		{"leading plus", `"search_concurrency":+1`, 2, 0, true},
		{"overflow", `"search_concurrency":18446744073709551616`, 2, 0, true},
		{"duplicate decoded field", `"search_concurrency":1,"search_concurrenc\u0079":1`, 2, 0, true},
		{"wrong case", `"Search_Concurrency":1`, 2, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := fmt.Sprintf(`"project_options":{"a":{%s}},"projects":`, tc.fields)
			data := strings.Replace(validProjectFixture, `"projects":`, options, 1)
			path := writeProjectFixture(t, data, 0600)
			if tc.invalid {
				dir := privateDataDir(t)
				// An invalid address makes any attempt to listen fail
				// immediately with a different diagnostic.
				err := serveProjects(t.Context(), config{
					projectConfig: path, queryConcurrency: tc.global, dir: dir, addr: "invalid",
				})
				if err == nil || (err.Error() != "invalid project configuration JSON" &&
					err.Error() != "search_concurrency must be less than both -query-concurrency and 64") {
					t.Fatalf("expected redacted startup refusal, got %v", err)
				}
				if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
					t.Fatalf("invalid startup touched storage: %v, %v", entries, err)
				}
				return
			}
			cfg, err := loadProjectConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := cfg.validateSearchConcurrency(tc.global); err != nil {
				t.Fatal(err)
			}
			if got := int(cfg.options["a"].SearchConcurrency); got != tc.limit || cfg.options["b"].SearchConcurrency != 0 {
				t.Fatalf("limits = %d and %d, want %d and omitted", got, cfg.options["b"].SearchConcurrency, tc.limit)
			}
		})
	}
}

func TestProjectConfigValidation(t *testing.T) {
	for _, mode := range []os.FileMode{0600, 0400} {
		cfg, err := loadProjectConfig(writeProjectFixture(t, validProjectFixture, mode))
		if err != nil || len(cfg.ids) != 2 || len(cfg.accounts) != 6 || cfg.policy.CurrentRevision() != 1 {
			t.Fatalf("load private config with mode %o: %v", mode, err)
		}
		for name, account := range cfg.accounts {
			if account.Monitor != (name == "monitor") {
				t.Errorf("unexpected monitor setting for %s", name)
			}
		}
	}
	for _, test := range []struct {
		name, before, after string
	}{
		{"duplicate project", `"a","b"`, `"a","a"`},
		{"dot project", `"a","b"`, `"a",".."`},
		{"path project", `"a","b"`, `"a","a/b"`},
		{"escaped project", `"a","b"`, `"a","%62"`},
		{"mixed-case project", `"a","b"`, `"a","A"`},
		{"leading separator", `"a","b"`, `"a","-b"`},
		{"duplicate decoded field", `"projects":`, `"projects":[],"projec\u0074s":`},
		{"unknown field", `"projects":`, `"fixture-secret":1,"projects":`},
		{"duplicate decoded account", `"svc":`, `"s\u0076c":{},"svc":`},
		{"invalid account", `"svc":`, `"svc:user":`},
		{"empty password", `"fixture-secret"`, `""`},
		{"invalid password", `"fixture-secret"`, `"fixture-secret\n"`},
		{"null account", `{"password":"fixture-secret","grants":{"a":["send"]}}`, `null`},
		{"missing grants", `,"grants":{"a":["send"]}`, ``},
		{"monitor missing grants", `"monitor":true,"grants":{}`, `"monitor":true`},
		{"monitor null grants", `"monitor":true,"grants":{}`, `"monitor":true,"grants":null`},
		{"monitor wrong type", `"monitor":true`, `"monitor":"true"`},
		{"monitor null", `"monitor":true`, `"monitor":null`},
		{"monitor wrong case", `"monitor":true`, `"Monitor":true`},
		{"duplicate decoded monitor", `"monitor":true`, `"monitor":false,"monit\u006fr":true`},
		{"monitor is not a project grant", `["send"]`, `["monitor"]`},
		{"unknown project grant", `"a":["send"]`, `"missing":["send"]`},
		{"duplicate decoded grant", `"a":["send"]`, `"a":["send"],"\u0061":["search"]`},
		{"duplicate permission", `["send"]`, `["send","send"]`},
		{"duplicate mapping grant", `["send"]`, `["manage_mappings","manage_mappings"]`},
		{"mapping grant wrong case", `["send"]`, `["Manage_Mappings"]`},
		{"unknown permission", `["send"]`, `["fixture-secret"]`},
		{"empty permission list", `["send"]`, `[]`},
		{"null permission list", `["send"]`, `null`},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := strings.Replace(validProjectFixture, test.before, test.after, 1)
			_, err := loadProjectConfig(writeProjectFixture(t, data, 0600))
			if err == nil || strings.Contains(err.Error(), "fixture-secret") {
				t.Fatalf("expected redacted config refusal, got %v", err)
			}
		})
	}
	for _, mode := range []os.FileMode{0640, 0644, 0700} {
		if _, err := loadProjectConfig(writeProjectFixture(t, validProjectFixture, mode)); err == nil {
			t.Errorf("accepted config with mode %o", mode)
		}
	}
	for _, data := range []string{
		strings.Repeat(" ", maxProjectConfigBytes+1), validProjectFixture + " {}",
		`{"projects":["a","b","c","d","e","f","g","h","i"],"accounts":{"svc":{"password":"p","grants":{}}}}`,
	} {
		if _, err := loadProjectConfig(writeProjectFixture(t, data, 0600)); err == nil {
			t.Fatal("accepted oversized or malformed project config")
		}
	}
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(writeProjectFixture(t, validProjectFixture, 0600), link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, fifo, link} {
		if _, err := loadProjectConfig(path); err == nil {
			t.Errorf("accepted nonregular project config %s", filepath.Base(path))
		}
	}
}

func TestProjectMappingPermissionReachesListener(t *testing.T) {
	const mappings = `{"mappings":[{"class_uid":3002,"pattern":"^app login user=(?P<name>[a-z]+)$","fields":{"user.name":"${name}","status_id":1}}]}`
	rules := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(rules, []byte(mappings), 0600); err != nil {
		t.Fatal(err)
	}
	fixture := fmt.Sprintf(`{"projects":["a","b"],"accounts":{
		"operator":{"password":"operator","grants":{"a":["send","search","manage_mappings"],"b":["search"]}},
		"reader":{"password":"reader","grants":{"a":["search"]}}
	},"project_options":{"a":{"ocsf_mappings":%q}}}`, rules)
	client, child := startSharedTimelineFixtureServer(t, fixture)
	t.Cleanup(func() { stopTimelineTestServer(t, child) })

	row := store.Row{TS: eventEpoch, Line: "app login user=ana"}
	raw := volumePayload(t, row)
	const project = "/projects/a"
	const apply = project + "/ocsf-mappings"
	sharedTimelineResponse(t, client, http.MethodPost, project+"/ingest", "operator", raw, http.StatusNoContent)
	invalid := strings.Replace(mappings, `"status_id":1`, `"status_id":9`, 1)
	sharedTimelineResponse(t, client, http.MethodPut, apply, "reader", invalid, http.StatusForbidden)
	sharedTimelineResponse(t, client, http.MethodGet, apply+"/status", "reader", "", http.StatusForbidden)
	sharedTimelineResponse(t, client, http.MethodPut, "/projects/b/ocsf-mappings", "operator", invalid, http.StatusForbidden)
	sharedTimelineResponse(t, client, http.MethodPut, apply, "operator", invalid, http.StatusBadRequest)

	got := sharedTimelineResponse(t, client, http.MethodGet, project+"/query?"+volumeBounds, "reader", "", http.StatusOK)
	if got != raw {
		t.Fatalf("raw query after rejected apply = %q, want %q", got, raw)
	}
	events := sharedTimelineResponse(t, client, http.MethodGet,
		project+"/events?"+volumeBounds+"&class_uid=3002&status_id=1", "reader", "", http.StatusOK)
	requireLocalEvents(t, []byte(events), []wantLocalEvent{{
		row: row, json: `{"class_uid":3002,"user":{"name":"ana"},"status_id":1}`,
	}})
}

func TestProjectConfigExplicitFalseMonitor(t *testing.T) {
	data := strings.Replace(validProjectFixture, `"monitor":true`, `"monitor":false`, 1)
	cfg, err := loadProjectConfig(writeProjectFixture(t, data, 0600))
	if err != nil || cfg.accounts["monitor"].Monitor {
		t.Fatalf("load explicit false monitor: %v", err)
	}
}

func TestProjectBackupPermissionConfig(t *testing.T) {
	for _, tc := range []struct {
		fields         string
		valid, allowed bool
	}{
		{"", true, false},
		{`"backup":true,`, true, true},
		{`"backup":false,`, true, false},
		{`"backup":null,`, false, false},
		{`"backup":"true",`, false, false},
		{`"backup":1,`, false, false},
		{`"Backup":true,`, false, false},
		{`"backup":true,"backu\u0070":false,`, false, false},
	} {
		t.Run(tc.fields, func(t *testing.T) {
			data := `{"projects":["a"],"accounts":{"op":{` + tc.fields + `"password":"secret","grants":{}}}}`
			cfg, err := loadProjectConfig(writeProjectFixture(t, data, 0600))
			if (err == nil) != tc.valid || err == nil && cfg.accounts["op"].Backup != tc.allowed {
				t.Fatalf("backup permission = %v, error %v", cfg.accounts["op"].Backup, err)
			}
		})
	}
}

func TestProjectFlags(t *testing.T) {
	for _, address := range []string{"127.0.0.1:0", "127.8.0.1:8080", "[::1]:8080"} {
		if _, err := parseFlags([]string{"-project-config=private.json", "-addr=" + address, "-backup-dir=backup", "-additional-data-dir=extra"}, io.Discard); err != nil {
			t.Errorf("loopback %q: %v", address, err)
		}
	}
	for _, address := range []string{"", ":8080", "localhost:8080", "0.0.0.0:8080", "[::]:8080", "192.0.2.1:8080", "127.0.0.1:http"} {
		if _, err := parseFlags([]string{"-project-config=private.json", "-addr=" + address}, io.Discard); err == nil {
			t.Errorf("accepted address %q", address)
		}
	}
	for _, arg := range []string{
		"-check-storage", "-storage-check-format=json", "-export-stopped",
		"-verify-upgrade-from=reference", "-follow-file=app.log",
		"-follow-journal", "-journal-file=journal", "-ocsf-mappings=mappings",
	} {
		_, err := parseFlags([]string{"-project-config=private.json", arg}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "is incompatible with -project-config") {
			t.Errorf("%q: %v", arg, err)
		}
	}
	if _, err := parseFlags([]string{"-project-config="}, io.Discard); err == nil {
		t.Error("accepted empty project-config flag")
	}
}

func TestProjectOptionsStrict(t *testing.T) {
	for _, tc := range []struct {
		options string
		valid   bool
	}{
		{`{"a":{"follow_files":["/tmp/a"],"follow_journals":["/tmp/j"],"follow_journal":true,"ocsf_mappings":"/tmp/m"}}`, true},
		{`{"missing":{}}`, false},
		{`{"a":{"follow_file":[]}}`, false},
		{`{"a":{"follow_journal":null}}`, false},
		{`{"a":{"follow_files":"/tmp/a"}}`, false},
		{`{"a":{},"\u0061":{}}`, false},
	} {
		data := strings.Replace(validProjectFixture, `"projects":`, `"project_options":`+tc.options+`,"projects":`, 1)
		cfg, err := loadProjectConfig(writeProjectFixture(t, data, 0600))
		if (err == nil) != tc.valid {
			t.Errorf("options %s: %v", tc.options, err)
			continue
		}
		if tc.valid && (len(cfg.options["a"].FollowFiles) != 1 || !bool(cfg.options["a"].FollowJournal)) {
			t.Error("options lost")
		}
	}
}

func TestProjectWriteConcurrencyConfig(t *testing.T) {
	for _, tc := range []struct {
		name, options string
		limit         int
		invalid       bool
	}{
		{"omitted", `{}`, 0, false},
		{"one", `{"a":{"write_concurrency": 1 }}`, 1, false},
		{"two with follower", `{"a":{"follow_journal":true,"write_concurrency":2}}`, 2, false},
		{"three", `{"a":{"write_concurrency":3}}`, 3, false},
		{"null", `{"a":{"write_concurrency":null}}`, 0, true},
		{"fraction", `{"a":{"write_concurrency":1.5}}`, 0, true},
		{"decimal", `{"a":{"write_concurrency":1.0}}`, 0, true},
		{"exponent", `{"a":{"write_concurrency":1e0}}`, 0, true},
		{"leading zero", `{"a":{"write_concurrency":01}}`, 0, true},
		{"leading plus", `{"a":{"write_concurrency":+1}}`, 0, true},
		{"string", `{"a":{"write_concurrency":"1"}}`, 0, true},
		{"boolean", `{"a":{"write_concurrency":true}}`, 0, true},
		{"array", `{"a":{"write_concurrency":[1]}}`, 0, true},
		{"zero", `{"a":{"write_concurrency":0}}`, 0, true},
		{"negative", `{"a":{"write_concurrency":-1}}`, 0, true},
		{"too high", `{"a":{"write_concurrency":4}}`, 0, true},
		{"overflow", `{"a":{"write_concurrency":18446744073709551616}}`, 0, true},
		{"duplicate", `{"a":{"write_concurrency":1,"write_concurrenc\u0079":2}}`, 0, true},
		{"unknown case", `{"a":{"Write_Concurrency":1}}`, 0, true},
		{"undeclared project", `{"c":{"write_concurrency":1}}`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := strings.Replace(validProjectFixture, `"projects":`, `"project_options":`+tc.options+`,"projects":`, 1)
			cfg, err := loadProjectConfig(writeProjectFixture(t, data, 0600))
			if tc.invalid {
				if err == nil {
					t.Fatalf("accepted %s", tc.options)
				}
				return
			}
			if got := int(cfg.options["a"].WriteConcurrency); err != nil || got != tc.limit || cfg.options["b"].WriteConcurrency != 0 {
				t.Fatalf("limits = %d and %d, err = %v", got, cfg.options["b"].WriteConcurrency, err)
			}
			if tc.name == "two with follower" && !cfg.options["a"].FollowJournal {
				t.Fatal("follow_journal was lost")
			}
		})
	}
}
