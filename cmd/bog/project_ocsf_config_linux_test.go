//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestProjectOCSFConfiguration(t *testing.T) {
	dir := t.TempDir()
	rules := filepath.Join(dir, "rules.json")
	config := filepath.Join(dir, "config.json")
	write := func(path, value string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	mapping := `{"mappings":[{"class_uid":3002,"pattern":"^login (?P<u>[a-z]+)$","fields":{"user.name":"${u}","status_id":1}}]}`
	write(rules, mapping)
	fixture := fmt.Sprintf(`{"projects":["alpha","beta"],"accounts":{"qa":{"password":"private-secret","grants":{"alpha":["search"],"beta":["search"]}}},"project_options":{"alpha":{"ocsf_mappings":%q}}}`, rules)
	write(config, fixture)
	cfg, err := loadProjectConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	projectors, _, err := loadProjectProjectors(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.ids) != 2 || projectors["alpha"] == nil || projectors["beta"] != nil {
		t.Fatalf("unexpected projectors: %#v", projectors)
	}
	write(rules, `{"mappings":[{"pattern":"private-mapping-content"}]}`)
	_, _, err = loadProjectProjectors(cfg)
	if err == nil || !strings.Contains(err.Error(), "alpha") || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), rules) {
		t.Fatalf("unsafe or missing diagnostic: %v", err)
	}
	write(config, strings.Replace(fixture, `"alpha":{"ocsf_mappings"`, `"undeclared":{"ocsf_mappings"`, 1))
	if _, err := loadProjectConfig(config); err == nil || !strings.Contains(err.Error(), "undeclared") {
		t.Fatalf("unknown project: %v", err)
	}
}

func TestProjectOCSFMappingsAcrossRestart(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	dir := privateDataDir(t)
	fixtures := t.TempDir()
	alphaRules := filepath.Join(fixtures, "alpha.json")
	betaRules := filepath.Join(fixtures, "beta.json")
	source := filepath.Join(fixtures, "alpha.log")
	config := filepath.Join(fixtures, "projects.json")
	const rule = `{"mappings":[{"class_uid":3002,"pattern":"^(?:[^ ]+ )?lab login user=(?P<u>[a-z]+)$","fields":{"user.name":"${u}","status_id":%d}}]}`
	write := func(path, value string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig := func(withBetaMapping bool) {
		t.Helper()
		beta := "{}"
		if withBetaMapping {
			beta = fmt.Sprintf(`{"ocsf_mappings":%q}`, betaRules)
		}
		write(config, fmt.Sprintf(`{"projects":["alpha","beta"],"accounts":{"qa":{"password":"qa","grants":{"alpha":["send","search"],"beta":["send","search"]}}},"project_options":{"alpha":{"follow_files":[%q],"ocsf_mappings":%q},"beta":%s}}`, source, alphaRules, beta))
	}
	row := func(second int, followed bool) store.Row {
		ts := eventEpoch.Add(time.Duration(second) * time.Second)
		line := "lab login user=ana"
		if followed {
			line = ts.Format(time.RFC3339) + " " + line
		}
		return store.Row{TS: ts, Line: line}
	}
	seed, walRow, followed := row(1, true), row(2, false), row(3, true)
	write(source, seed.Line+"\n")
	write(alphaRules, fmt.Sprintf(rule, 1))
	writeConfig(false)

	addr, client := startupTestAddress(t)
	client.http.Timeout = 2 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, dir, addr.String(), "", "-project-config", config)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 5*time.Second); err != nil {
			t.Fatalf("shutdown: %v: %s", err, p.logs.String())
		}
	}
	request := func(method, path, payload string, code int) string {
		t.Helper()
		return sharedTimelineResponse(t, client, method, path, "qa", payload, code)
	}
	raw := func(id string) string {
		t.Helper()
		return request(http.MethodGet, "/projects/"+id+"/query?"+volumeBounds, "", http.StatusOK)
	}
	waitForAlpha := func(want ...store.Row) {
		t.Helper()
		expected := volumePayload(t, want...)
		for deadline := time.Now().Add(5 * time.Second); ; {
			got := raw("alpha")
			if got == expected {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("alpha raw query did not reach expected rows: %q", got)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	checkEvents := func(id string, status int, rows ...store.Row) {
		t.Helper()
		query := fmt.Sprintf("/projects/%s/events?%s&class_uid=3002&user.name=ana&status_id=%d", id, volumeBounds, status)
		var want []wantLocalEvent
		for _, row := range rows {
			want = append(want, wantLocalEvent{row, fmt.Sprintf(`{"class_uid":3002,"user":{"name":"ana"},"status_id":%d}`, status)})
		}
		requireLocalEvents(t, []byte(request(http.MethodGet, query, "", http.StatusOK)), want)
	}

	p := start()
	waitForAlpha(seed)
	for _, id := range []string{"alpha", "beta"} {
		request(http.MethodPost, "/projects/"+id+"/ingest", volumePayload(t, walRow), http.StatusNoContent)
	}
	checkEvents("alpha", 1, seed, walRow)
	checkEvents("beta", 1)
	checkEvents("beta", 2)
	stop(p)

	// Cover the first row only, leaving the second in the committed WAL.
	cfg, err := loadProjectConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	projectors, _, err := loadProjectProjectors(cfg)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := openProjectStorageWithProjectors(t.Context(), dir, cfg.ids, projectors)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(storage.projects[0].active.compact(t.Context(), compactionJob{cutoff: 1}), boundedShutdown(storage.close)); err != nil {
		t.Fatal(err)
	}

	write(alphaRules, fmt.Sprintf(rule, 2))
	write(betaRules, fmt.Sprintf(rule, 1))
	writeConfig(true)
	p = start()
	f, err := os.OpenFile(source, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(followed.Line + "\n")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	waitForAlpha(seed, walRow, followed)
	checkEvents("alpha", 2, seed, walRow, followed)
	checkEvents("alpha", 1)
	checkEvents("beta", 1, walRow)
	checkEvents("beta", 2)
	requireRawEventRows(t, strings.NewReader(raw("beta")), []store.Row{walRow})
	stop(p)
}
