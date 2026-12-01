package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestPrepareUpgradeLiveSharedBackup(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	for _, paired := range []bool{false, true} {
		t.Run(fmt.Sprintf("paired=%v", paired), func(t *testing.T) {
			primary, backups, work := privateDataDir(t), privateDataDir(t), privateDataDir(t)
			additional := ""
			mapping := runtimeMappingCandidate(t, 1)
			const accounts = `"accounts":{"op":{"password":"private-op","backup":true,"grants":{"a":["search","manage_mappings","send"],"b":["search","send"]}}}`
			configData := `{"projects":["b","a"],` + accounts + `}`
			var rules string
			if !paired {
				rules = writeProjectFixture(t, string(mapping.JSON), 0600)
				configData = fmt.Sprintf(`{"projects":["b","a"],%s,"project_options":{"a":{"ocsf_mappings":%q}}}`, accounts, rules)
			}
			config := writeProjectFixture(t, configData, 0600)
			server, client := startRecoveryServer(t, binary, primary, "", config, backups)
			row := store.Row{TS: recoveryStart, Line: "LOGIN ana  café"}
			requireRecoveryResponse(t, client, http.MethodPost, "/projects/a/ingest", "op", volumePayload(t, row, row), 204)
			if paired {
				stopRecoveryServer(t, server)
				additional = privateDataDir(t)
				server, client = startRecoveryServer(t, binary, primary, additional, config, backups)
				requireRecoveryResponse(t, client, http.MethodPut, "/projects/a/ocsf-mappings", "op", string(mapping.JSON), 202)
				waitForRuntimeMapping(t, func() httpapi.MappingBuildState {
					out := requireRecoveryResponse(t, client, http.MethodGet, "/projects/a/ocsf-mappings/status", "op", "", 200)
					var status httpapi.MappingStatus
					requireCheckpointOK(t, json.Unmarshal([]byte(out.body), &status))
					return status.State
				}, httpapi.MappingReady)
			}
			requireRecoveryResponse(t, client, http.MethodPost, "/projects/b/ingest", "op", volumePayload(t, row), 204)
			out := requireRecoveryResponse(t, client, http.MethodPost, "/backups", "op", `{"name":"base"}`, 201)
			want := decodeRecoveryReceipt(t, []byte(out.body))
			if want.Rows != 3 {
				t.Fatalf("backup rows = %d, want 3", want.Rows)
			}

			// The running installation already has its settings. Rehearsal
			// must rely on the bundle when those external files are absent.
			requireCheckpointOK(t, os.Remove(config))
			if rules != "" {
				requireCheckpointOK(t, os.Remove(rules))
			}
			bundlePath := filepath.Join(backups, "base")
			paths := []string{primary, bundlePath}
			if paired {
				paths = append(paths, additional)
			}
			snapshots := make([]map[string][sha256.Size]byte, len(paths))
			for i, path := range paths {
				snapshots[i] = upgradeTreeContents(t, path)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", "-c", `umask 0777; exec "$@"`, "bog-prepare", binary,
				"prepare-upgrade", "-backup", bundlePath, "-work-dir", work)
			cmd.WaitDelay = 2 * time.Second
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			output, err := cmd.Output()
			if err != nil {
				t.Fatalf("prepare-upgrade: %v: %s", err, stderr.String())
			}
			var receipt preparedUpgradeReceipt
			var fields map[string]json.RawMessage
			requireCheckpointOK(t, json.Unmarshal(output, &fields))
			if len(fields) != 6 || bytes.Count(output, []byte("\n")) != 1 {
				t.Fatalf("want one six-field receipt, got %s", output)
			}
			requireCheckpointOK(t, json.Unmarshal(output, &receipt))
			digest, err := upgradeSettingsDigest([]byte(configData), map[string]*ingest.EventProjector{"a": mapping.Projector})
			requireCheckpointOK(t, err)
			binaryBytes, err := os.ReadFile(binary)
			requireCheckpointOK(t, err)
			candidate := sha256.Sum256(binaryBytes)
			if receipt.Version != 2 || receipt.CandidateSHA256 != fmt.Sprintf("%x", candidate) || receipt.Receipt != want || receipt.SettingsSHA256 != digest ||
				!backupDigestPattern.MatchString(receipt.SettingsSHA256) || stderr.Len() != 0 {
				t.Fatalf("unexpected receipt %s with stderr %q", output, stderr.String())
			}
			checkPreparedVolumeMetadata(t, bundlePath, receipt.SourceVolumes, primary, additional)
			requireEmptyUpgradeWork(t, work)
			for i, path := range paths {
				if !reflect.DeepEqual(snapshots[i], upgradeTreeContents(t, path)) {
					t.Fatalf("preparation changed %s", path)
				}
			}
			// Probe the live source after scratch creation and before
			// rehearsal finishes, without depending on process timing.
			probed := false
			live := &upgradeScratchContext{Context: ctx, work: work, onScratch: func() {
				probe := store.Row{TS: recoveryStart.Add(time.Second), Line: "live probe after the backup"}
				requireRecoveryResponse(t, client, http.MethodPost, "/projects/a/ingest", "op", volumePayload(t, probe), 204)
				res := requireRecoveryResponse(t, client, http.MethodGet, "/projects/a/query?"+recoveryBounds+"&contains=live%20probe", "op", "", 200)
				if res.body != volumePayload(t, probe) {
					t.Fatalf("live probe differs: %q", res.body)
				}
				probed = true
			}}
			var repeated bytes.Buffer
			code, err := runPrepareUpgrade(live, []string{"-backup", bundlePath, "-work-dir", work}, &repeated, io.Discard)
			var repeatedReceipt preparedUpgradeReceipt
			requireCheckpointOK(t, json.Unmarshal(repeated.Bytes(), &repeatedReceipt))
			selfBytes, readErr := os.ReadFile("/proc/self/exe")
			requireCheckpointOK(t, readErr)
			selfDigest := sha256.Sum256(selfBytes)
			if repeatedReceipt.CandidateSHA256 != fmt.Sprintf("%x", selfDigest) {
				t.Fatalf("repeat candidate digest = %q", repeatedReceipt.CandidateSHA256)
			}
			repeatedReceipt.CandidateSHA256 = receipt.CandidateSHA256
			if code != 0 || err != nil || !probed || !reflect.DeepEqual(receipt, repeatedReceipt) {
				t.Fatalf("repeat rehearsal gave exit %d, stdout %q, probe %v and error %v", code, repeated.String(), probed, err)
			}
			requireEmptyUpgradeWork(t, work)
			stopRecoveryServer(t, server)

			if paired {
				// The last image is checked too, after earlier images were
				// already copied into the rehearsal roots.
				tail := filepath.Join(bundlePath, "image-1-b", "bog.wal.tail")
				requireCheckpointOK(t, os.WriteFile(tail, []byte("corrupted suffix"), 0600))
				var stdout bytes.Buffer
				code, err := runPrepareUpgrade(t.Context(), []string{"-backup", bundlePath, "-work-dir", work}, &stdout, io.Discard)
				if code != 1 || !errors.Is(err, backup.ErrIntegrity) || !strings.Contains(err.Error(), "project \"b\" volume 1") || stdout.Len() != 0 {
					t.Fatalf("corrupt backup gave exit %d, stdout %q, error %v", code, stdout.String(), err)
				}
				requireEmptyUpgradeWork(t, work)
			} else {
				testPrepareUpgradeIsolation(t, bundlePath, primary)
			}
		})
	}
}

func checkPreparedVolumeMetadata(t *testing.T, path string, volumes []backup.SharedVolume, primary, additional string) {
	t.Helper()
	bundle, err := backup.OpenShared(path)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, bundle.Close()) }()
	want := bundle.SourceVolumes()
	if !slices.Equal(volumes, want) || want[0].Path != primary ||
		(additional == "" && len(want) != 1) || (additional != "" && (len(want) != 2 || want[1].Path != additional)) {
		t.Fatalf("bad receipt source volumes: %+v, expected %+v for %q and %q", volumes, want, primary, additional)
	}
	want[0].Path = "changed returned copy"
	if !slices.Equal(volumes, bundle.SourceVolumes()) {
		t.Fatal("SourceVolumes exposed manifest backing storage")
	}
}

func testPrepareUpgradeIsolation(t *testing.T, bundle, source string) {
	t.Helper()
	requireCheckpointOK(t, os.Chmod(filepath.Dir(source), 0700))
	sourceChild := filepath.Join(source, "empty")
	requireCheckpointOK(t, os.Mkdir(sourceChild, 0700))
	alias := filepath.Join(t.TempDir(), "alias")
	requireCheckpointOK(t, os.Symlink(source, alias))
	parent := filepath.Dir(bundle)
	public := privateDataDir(t)
	requireCheckpointOK(t, os.Chmod(public, 0750))
	occupied := privateDataDir(t)
	requireCheckpointOK(t, os.WriteFile(filepath.Join(occupied, "keep"), []byte("sentinel"), 0600))
	for _, tc := range []struct {
		name, work, diagnostic string
	}{
		{"source", source, "source volume"},
		{"source child through symlink", filepath.Join(alias, "empty"), "source volume"},
		{"source ancestor", filepath.Dir(source), "source volume"},
		{"bundle", bundle, "backup bundle"},
		{"bundle ancestor", parent, "backup bundle"},
		{"bundle child", filepath.Join(bundle, "image-0-a"), "backup bundle"},
		{"symlink final component", alias, "open -work-dir"},
		{"public directory", public, "mode 0700"},
		{"nonempty directory", occupied, "must be empty"},
		{"missing directory", filepath.Join(t.TempDir(), "absent"), "open -work-dir"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout bytes.Buffer
			code, err := runPrepareUpgrade(t.Context(), []string{"-backup", bundle, "-work-dir", tc.work}, &stdout, io.Discard)
			if code != 1 || err == nil || !strings.Contains(err.Error(), tc.diagnostic) || stdout.Len() != 0 {
				t.Fatalf("exit %d, stdout %q, error %v", code, stdout.String(), err)
			}
		})
	}
	requireEmptyUpgradeWork(t, sourceChild)
	moved := filepath.Join(t.TempDir(), "moved-source")
	requireCheckpointOK(t, os.Rename(source, moved))
	var aliasStdout bytes.Buffer
	code, err := runPrepareUpgrade(t.Context(), []string{"-backup", bundle, "-work-dir", filepath.Join(moved, "empty")}, &aliasStdout, io.Discard)
	if code != 1 || err == nil || !strings.Contains(err.Error(), "recorded source volume") || aliasStdout.Len() != 0 {
		t.Fatalf("recorded identity alias gave exit %d, stdout %q, error %v", code, aliasStdout.String(), err)
	}
	requireEmptyUpgradeWork(t, filepath.Join(moved, "empty"))

	sentinel, err := os.ReadFile(filepath.Join(occupied, "keep"))
	requireCheckpointOK(t, err)
	if string(sentinel) != "sentinel" {
		t.Fatal("preparation changed a file in a rejected work directory")
	}

	work := privateDataDir(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var hookErr error
	hook := &upgradeScratchContext{Context: ctx, work: work, onScratch: func() {
		hookErr = os.WriteFile(filepath.Join(work, "unrelated"), []byte("keep"), 0600)
		cancel()
	}}
	args := []string{"-backup", bundle, "-work-dir", work}
	var stdout bytes.Buffer
	code, err = runPrepareUpgrade(hook, args, &stdout, io.Discard)
	if code != 1 || !errors.Is(err, context.Canceled) || stdout.Len() != 0 {
		t.Fatalf("canceled preparation gave exit %d, stdout %q, error %v", code, stdout.String(), err)
	}
	requireCheckpointOK(t, hookErr)
	entries, err := os.ReadDir(work)
	requireCheckpointOK(t, err)
	if len(entries) != 1 || entries[0].Name() != "unrelated" {
		t.Fatalf("expected cleanup of only the owned scratch, got %v", entries)
	}

	requireCheckpointOK(t, os.Remove(filepath.Join(work, "unrelated")))
	code, err = runPrepareUpgrade(t.Context(), args, upgradeErrorWriter{syscall.EIO}, io.Discard)
	if code != 1 || !errors.Is(err, syscall.EIO) {
		t.Fatalf("receipt write failure gave exit %d, error %v", code, err)
	}
	requireEmptyUpgradeWork(t, work)
}

func TestPrepareUpgradeMountAliases(t *testing.T) {
	const mountinfo = `11 0 8:1 / / rw - ext4 /dev/root rw
12 11 8:1 /live/root/candidate\040work /alias rw - ext4 /dev/root rw
13 11 8:1 /live /ancestor rw - ext4 /dev/root rw
14 11 8:2 / /bundle/mounted rw - ext4 /dev/other rw
15 11 8:2 /inner /elsewhere rw - ext4 /dev/other rw
16 11 8:3 /live/root /independent rw - ext4 /dev/different rw
17 11 8:1 /live/root2 /adjacent rw - ext4 /dev/root rw
`
	mounts, err := parseUpgradeMounts(strings.NewReader(mountinfo))
	requireCheckpointOK(t, err)
	if mounts[1].root != "/live/root/candidate work" {
		t.Fatalf("mountinfo path escapes were preserved: %+v", mounts[1])
	}
	for _, tc := range []struct {
		work, protected string
		overlap         bool
	}{
		{"/alias", "/live/root", true},
		{"/ancestor/root/child", "/live/root", true},
		{"/ancestor", "/live/root", true},
		{"/elsewhere", "/bundle", true},
		{"/independent", "/live/root", false},
		{"/adjacent", "/live/root", false},
	} {
		if got := upgradeMountOverlap(tc.work, tc.protected, mounts); got != tc.overlap {
			t.Errorf("work %q, protected %q: overlap = %v, want %v", tc.work, tc.protected, got, tc.overlap)
		}
	}
}

type upgradeScratchContext struct {
	context.Context
	work      string
	once      sync.Once
	onScratch func()
}

func (c *upgradeScratchContext) Err() error {
	if entries, err := os.ReadDir(c.work); err == nil && len(entries) != 0 {
		c.once.Do(c.onScratch)
	}
	return c.Context.Err()
}

func requireEmptyUpgradeWork(t *testing.T, work string) {
	t.Helper()
	entries, err := os.ReadDir(work)
	requireCheckpointOK(t, err)
	if len(entries) != 0 {
		t.Fatalf("unexpected scratch entries in %q: %v", work, entries)
	}
}

func upgradeTreeContents(t *testing.T, root string) map[string][sha256.Size]byte {
	t.Helper()
	files := make(map[string][sha256.Size]byte)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			files[path] = [sha256.Size]byte{}
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[path] = sha256.Sum256(data)
		return nil
	})
	requireCheckpointOK(t, err)
	return files
}

func TestPrepareUpgradeFlagErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		code int
	}{
		{"help", []string{"-help"}, 0},
		{"no flags", nil, 2},
		{"no work directory", []string{"-backup", "path"}, 2},
		{"no backup", []string{"-work-dir", "path"}, 2},
		{"extra argument", []string{"-backup", "path", "-work-dir", "path", "extra"}, 2},
		{"unknown flag", []string{"-data-dir", "path"}, 2},
		{"legacy bundle", []string{"-backup", privateDataDir(t), "-work-dir", privateDataDir(t)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code, err := runPrepareUpgrade(t.Context(), tc.args, &stdout, &stderr)
			if code != tc.code || (err == nil) != (tc.code == 0) || stdout.Len() != 0 {
				t.Fatalf("exit %d, stdout %q, error %v", code, stdout.String(), err)
			}
			if tc.code == 0 && !strings.Contains(stderr.String(), "Usage of bog prepare-upgrade:") {
				t.Fatalf("no command help: %q", stderr.String())
			}
		})
	}
}

func TestUpgradeSettingsDigest(t *testing.T) {
	const config = `{"projects":["a","b"],"accounts":{"reader":{"password":"before","grants":{"a":["search","export"]}}}}`
	const reordered = `{
		"project_options":{"a":{"ocsf_mappings":"/moved/rules.json"}},
		"accounts":{"reader":{"grants":{"a":["export","search"]},"password":"before"}},
		"projects":["b","a"]
	}`
	first, second := runtimeMappingCandidate(t, 1).Projector, runtimeMappingCandidate(t, 2).Projector
	projectors := map[string]*ingest.EventProjector{"a": first}
	want, err := upgradeSettingsDigest([]byte(config), projectors)
	requireCheckpointOK(t, err)
	for _, tc := range []struct {
		name, config string
		projectors   map[string]*ingest.EventProjector
		equal        bool
	}{
		{"equivalent", reordered, projectors, true},
		{"password", strings.Replace(config, "before", "after", 1), projectors, false},
		{"grant", strings.Replace(config, "export", "send", 1), projectors, false},
		{"backup grant", strings.Replace(config, `"password"`, `"backup":true,"password"`, 1), projectors, false},
		{"project options", strings.Replace(reordered, `"ocsf_mappings"`, `"write_concurrency":2,"ocsf_mappings"`, 1), projectors, false},
		{"new rules", config, map[string]*ingest.EventProjector{"a": second}, false},
		{"removed rules", config, nil, false},
		{"moved rules to another project", config, map[string]*ingest.EventProjector{"b": first}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := upgradeSettingsDigest([]byte(tc.config), tc.projectors)
			requireCheckpointOK(t, err)
			if !backupDigestPattern.MatchString(got) || (got == want) != tc.equal {
				t.Fatalf("digest %s, original %s, want equal %v", got, want, tc.equal)
			}
		})
	}
}
