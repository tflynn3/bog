//go:build linux

package main

import (
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"unicode"

	"bog/internal/httpapi"
	"bog/internal/streampolicy"
)

const (
	maxProjects           = 8
	maxProjectAccounts    = 256
	maxProjectConfigBytes = 256 << 10
)

type projectConfigFile struct {
	Projects []string                  `json:"projects"`
	Accounts map[string]projectAccount `json:"accounts"`
	Options  map[string]projectOptions `json:"project_options,omitempty"`
}

type projectOptions struct {
	FollowFiles       []string                 `json:"follow_files,omitempty"`
	FollowJournals    []string                 `json:"follow_journals,omitempty"`
	FollowJournal     projectMonitor           `json:"follow_journal,omitempty"`
	OCSFMappings      string                   `json:"ocsf_mappings,omitempty"`
	WriteConcurrency  projectWriteConcurrency  `json:"write_concurrency,omitzero"`
	SearchConcurrency projectSearchConcurrency `json:"search_concurrency,omitzero"`
}

type projectAccount struct {
	Password string              `json:"password"`
	Grants   map[string][]string `json:"grants"`
	Monitor  projectMonitor      `json:"monitor,omitzero"`
	Backup   projectBackup       `json:"backup,omitzero"`
}

type projectBackup bool

func (b *projectBackup) UnmarshalJSON(data []byte) error {
	switch string(data) {
	case "true":
		*b = true
	case "false":
		*b = false
	default:
		return errors.New("backup must be a boolean")
	}
	return nil
}

type projectMonitor bool

func (m *projectMonitor) UnmarshalJSON(data []byte) error {
	switch string(data) {
	case "true":
		*m = true
	case "false":
		*m = false
	default:
		return errors.New("monitor must be a boolean")
	}
	return nil
}

// Zero represents omission. JSON must explicitly supply one of the three
// supported integer limits.
type projectWriteConcurrency int

func (c *projectWriteConcurrency) UnmarshalJSON(data []byte) error {
	n, err := strconv.Atoi(string(data))
	if err != nil || n < 1 || n > 3 {
		return errors.New("write_concurrency must be an integer from 1 to 3")
	}
	*c = projectWriteConcurrency(n)
	return nil
}

// Zero represents omission. The effective upper bound depends on the
// listener's query concurrency and is checked before opening storage.
type projectSearchConcurrency int

func (c *projectSearchConcurrency) UnmarshalJSON(data []byte) error {
	n, err := strconv.Atoi(string(data))
	if err != nil || n < 1 {
		return errors.New("search_concurrency must be a positive integer")
	}
	*c = projectSearchConcurrency(n)
	return nil
}

type projectConfig struct {
	data     []byte
	ids      []string
	accounts map[string]httpapi.ProjectAccount
	policy   *streampolicy.Engine
	options  map[string]projectOptions
}

func (c projectConfig) validateSearchConcurrency(queryConcurrency int) error {
	ceiling := min(queryConcurrency, maxProjectConnections)
	for _, options := range c.options {
		if options.SearchConcurrency != 0 && int(options.SearchConcurrency) >= ceiling {
			return fmt.Errorf("search_concurrency must be less than both -query-concurrency and %d", maxProjectConnections)
		}
	}
	return nil
}

func validateProjectFlags(fs *flag.FlagSet, path string, addr string) error {
	var enabled bool
	var incompatible string
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "project-config":
			enabled = true
		case "check-storage", "storage-check-format", "export-stopped",
			"verify-upgrade-from", "follow-file", "follow-journal", "journal-file", "ocsf-mappings":
			incompatible = f.Name
		}
	})
	if !enabled {
		return nil
	}
	if path == "" {
		return errors.New("project-config requires a private JSON file")
	}
	if incompatible != "" {
		return fmt.Errorf("-%s is incompatible with -project-config", incompatible)
	}
	return validateProjectAddress(addr)
}

func loadProjectConfig(path string) (_ projectConfig, err error) {
	// NONBLOCK prevents an unexpected FIFO from hanging startup. Stat the open
	// descriptor so a pathname replacement cannot change the file we validate.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return projectConfig{}, errors.New("open project configuration file")
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, errors.New("close project configuration file"))
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return projectConfig{}, errors.New("stat project configuration file")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) || !privateFile(info.Mode()) {
		return projectConfig{}, errors.New("project configuration must be a service-owned regular file with mode 0600 or 0400")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxProjectConfigBytes+1))
	if err != nil {
		return projectConfig{}, errors.New("read project configuration file")
	}
	if len(data) > maxProjectConfigBytes {
		return projectConfig{}, errors.New("project configuration file exceeds size limit")
	}
	return parseProjectConfig(data)
}

func decodeProjectConfig(data []byte) (projectConfigFile, error) {
	var file projectConfigFile
	// JSON v2 rejects duplicate decoded names and invalid UTF-8 by default.
	// Diagnostics deliberately omit decoder errors and configuration values.
	if err := json.Unmarshal(data, &file, json.RejectUnknownMembers(true)); err != nil {
		return file, errors.New("invalid project configuration JSON")
	}
	return file, nil
}

func parseProjectConfig(data []byte) (projectConfig, error) {
	file, err := decodeProjectConfig(data)
	if err != nil {
		return projectConfig{}, err
	}
	cfg, err := compileProjectConfig(file)
	if err == nil {
		cfg.data = data
	}
	return cfg, err
}

func privateFile(mode os.FileMode) bool {
	return mode == 0600 || mode == 0400
}

func compileProjectConfig(file projectConfigFile) (projectConfig, error) {
	if len(file.Projects) == 0 || len(file.Projects) > maxProjects {
		return projectConfig{}, fmt.Errorf("project configuration requires 1 to %d projects", maxProjects)
	}
	if len(file.Accounts) == 0 || len(file.Accounts) > maxProjectAccounts {
		return projectConfig{}, fmt.Errorf("project configuration requires 1 to %d accounts", maxProjectAccounts)
	}
	redactor, err := streampolicy.NewLiteralRedactor(nil)
	if err != nil {
		return projectConfig{}, err
	}
	revision := streampolicy.Revision{Number: 1}
	scopes := make(map[string]streampolicy.Scope, len(file.Projects))
	for _, id := range file.Projects {
		if !validProjectID(id) {
			return projectConfig{}, errors.New("invalid project ID in project configuration")
		}
		if _, exists := scopes[id]; exists {
			return projectConfig{}, errors.New("duplicate project ID in project configuration")
		}
		scope := httpapi.ProjectScope(id)
		scopes[id] = scope
		revision.Streams = append(revision.Streams, streampolicy.StreamPolicy{
			Scope: scope, RedactionVersion: "identity", Redactor: redactor,
		})
	}

	for id := range file.Options {
		if _, ok := scopes[id]; !ok {
			return projectConfig{}, errors.New("project options reference undeclared project")
		}
	}

	accounts := make(map[string]httpapi.ProjectAccount, len(file.Accounts))
	for name, account := range file.Accounts {
		if !validProjectAccount(name, account) {
			return projectConfig{}, errors.New("invalid account in project configuration")
		}
		accounts[name] = httpapi.ProjectAccount{
			PasswordDigest: sha256.Sum256([]byte(account.Password)),
			Monitor:        bool(account.Monitor),
			Backup:         bool(account.Backup),
		}
		for id, permissions := range account.Grants {
			scope, exists := scopes[id]
			if !exists {
				return projectConfig{}, errors.New("grant references undeclared project")
			}
			grant, err := compileProjectGrant(name, scope, permissions)
			if err != nil {
				return projectConfig{}, err
			}
			revision.Grants = append(revision.Grants, grant)
		}
	}
	policy := &streampolicy.Engine{}
	if err := policy.Activate(revision); err != nil {
		return projectConfig{}, err
	}
	return projectConfig{ids: file.Projects, accounts: accounts, policy: policy, options: file.Options}, nil
}

func compileProjectGrant(name string, scope streampolicy.Scope, permissions []string) (streampolicy.Grant, error) {
	grant := streampolicy.Grant{Principal: name, Scope: scope}
	if len(permissions) == 0 {
		return grant, errors.New("empty project grant")
	}
	for _, permission := range permissions {
		var enabled *bool
		switch permission {
		case "send":
			enabled = &grant.Ingest
		case "search":
			enabled = &grant.Query
		case "export":
			enabled = &grant.Export
		case "manage_mappings":
			enabled = &grant.ManageMappings
		default:
			return grant, errors.New("unknown project permission")
		}
		if *enabled {
			return grant, errors.New("duplicate project permission")
		}
		*enabled = true
	}
	return grant, nil
}

func validProjectID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for i, c := range id {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || (i > 0 && (c == '-' || c == '_')) {
			continue
		}
		return false
	}
	return true
}

func validProjectAccount(name string, account projectAccount) bool {
	if len(name) == 0 || len(name) > 64 || len(account.Password) == 0 || len(account.Password) > 1024 || account.Grants == nil {
		return false
	}
	for _, c := range name {
		if c < '!' || c > '~' || c == ':' {
			return false
		}
	}
	return strings.IndexFunc(account.Password, unicode.IsControl) < 0
}
