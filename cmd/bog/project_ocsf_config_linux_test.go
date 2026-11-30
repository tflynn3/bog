//go:build linux

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
	cfg, _, projectors, err := loadProjectOptions(config)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.ids) != 2 || projectors["alpha"] == nil || projectors["beta"] != nil {
		t.Fatalf("unexpected projectors: %#v", projectors)
	}
	write(rules, `{"mappings":[{"pattern":"private-mapping-content"}]}`)
	_, _, _, err = loadProjectOptions(config)
	if err == nil || !strings.Contains(err.Error(), "alpha") || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), rules) {
		t.Fatalf("unsafe or missing diagnostic: %v", err)
	}
	write(config, strings.Replace(fixture, `"alpha":{"ocsf_mappings"`, `"undeclared":{"ocsf_mappings"`, 1))
	if _, _, _, err := loadProjectOptions(config); err == nil || !strings.Contains(err.Error(), "undeclared") {
		t.Fatalf("unknown project: %v", err)
	}
}
