package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestStorageCheckCommand(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	t.Run("lock and restart", func(t *testing.T) {
		dir, other := privateDataDir(t), privateDataDir(t)
		probe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		addr := probe.Addr().(*net.TCPAddr)
		if err := probe.Close(); err != nil {
			t.Fatal(err)
		}
		client := newServiceClient(addr.String())
		start := func() *child {
			t.Helper()
			p := startChild(t, binary, dir, addr.String(), "")
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			waitForCrashTestHealth(t, ctx, client, p, addr.Port)
			return p
		}
		stop := func(p *child) {
			t.Helper()
			if err := p.signalAndWait(t, syscall.SIGTERM, 5*time.Second); err != nil {
				t.Fatalf("server shutdown: %v: %s", err, p.logs.String())
			}
		}
		p := start()
		const row = `{"ts":"2026-01-02T00:00:00Z","line":"storage-ready"}` + "\n"
		client.expect(t, http.MethodPost, "/ingest", row, http.StatusNoContent)
		expectStorageCheck(t, binary, dir, addr.String(), "data directory is locked", "stop the process using it and retry")
		expectJSONStorageCheck(t, binary, dir, addr.String(), storageCheckResult{
			Reason:    "directory_locked",
			Operation: "lock_data_directory",
			NextStep:  "Stop the Bog process using this directory and retry.",
		})
		expectStorageCheck(t, binary, other, addr.String())
		requireEmptyStorageCheckDir(t, other)
		client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
		stop(p)

		expectJSONStorageCheck(t, binary, dir, addr.String(), storageCheckResult{})
		expectStorageCheck(t, binary, dir, addr.String())
		p = start()
		body := client.expect(t, http.MethodGet,
			"/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z&limit=10", "", http.StatusOK)
		if string(body) != row {
			t.Fatalf("query after check and restart = %q, want %q", body, row)
		}
		stop(p)
	})

	t.Run("permissions", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("permission checks require a non-root service user")
		}
		for _, tc := range []struct {
			name          string
			parent        bool
			mode          os.FileMode
			textOperation string
			textGuidance  string
			result        storageCheckResult
		}{
			{
				name: "parent execute and write only", parent: true, mode: 0300,
				textOperation: "open data directory parent",
				textGuidance:  "grant the service user read and search access to the parent directory",
				result: storageCheckResult{
					Reason:    "parent_access_denied",
					Operation: "open_data_directory_parent",
					NextStep:  "Grant the service user read and search access to the parent directory and retry.",
				},
			},
			{
				name: "data read and execute only", mode: 0500,
				textOperation: "write data directory",
				textGuidance:  "grant the service user write and search access to the data directory",
				result: storageCheckResult{
					Reason:    "data_directory_access_denied",
					Operation: "write_data_directory",
					NextStep:  "Grant the service user write and search access to the data directory and retry.",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := privateDataDir(t)
				path := dir
				if tc.parent {
					path = filepath.Dir(dir)
				}
				if err := os.Chmod(path, tc.mode); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := os.Chmod(path, 0700); err != nil {
						t.Errorf("restore directory permissions: %v", err)
					}
				})
				expectStorageCheck(t, binary, dir, "invalid-address", tc.textOperation, tc.textGuidance)
				expectJSONStorageCheck(t, binary, dir, "invalid-address", tc.result)
				if err := os.Chmod(path, 0700); err != nil {
					t.Fatal(err)
				}
				requireEmptyStorageCheckDir(t, dir)
				expectStorageCheck(t, binary, dir, "invalid-address")
				expectJSONStorageCheck(t, binary, dir, "invalid-address", storageCheckResult{})
				requireEmptyStorageCheckDir(t, dir)
			})
		}
	})

	t.Run("full filesystem", func(t *testing.T) {
		mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
		if mount == "" {
			t.Skip("requires a private tmpfs via SLIPWAY_PARAM_ENOSPC_MOUNT")
		}
		var fs syscall.Statfs_t
		if err := syscall.Statfs(mount, &fs); err != nil {
			t.Fatal(err)
		}
		const tmpfsMagic = 0x01021994
		if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (128<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
			t.Fatalf("want an empty private tmpfs of at most 128 MiB: %+v", fs)
		}
		dir, filler := eventTestDiskPaths(t, mount)
		fillEventTestDisk(t, filler)
		if err := syscall.Statfs(dir, &fs); err != nil {
			t.Fatal(err)
		}
		if fs.Ffree < 3 {
			t.Fatalf("need free inodes to reach the scratch payload write: %+v", fs)
		}
		expectJSONStorageCheck(t, binary, dir, "invalid-address", storageCheckResult{
			Reason:    "insufficient_space",
			Operation: "write_scratch_file",
			NextStep:  "Free space on the data filesystem and retry.",
		})
		requireEmptyStorageCheckDir(t, dir)
		if err := os.Remove(filler); err != nil {
			t.Fatal(err)
		}
		expectJSONStorageCheck(t, binary, dir, "invalid-address", storageCheckResult{})
		requireEmptyStorageCheckDir(t, dir)
	})

	t.Run("path and format", func(t *testing.T) {
		dir := privateDataDir(t)
		expectJSONStorageCheck(t, binary, dir+"/.", "invalid-address", storageCheckResult{})
		missing := filepath.Join(dir, `missing "directory"`)
		expectJSONStorageCheck(t, binary, missing, "invalid-address", storageCheckResult{
			Reason:    "data_directory_not_found",
			Operation: "open_data_directory",
			NextStep:  "Create the service-owned data directory or correct -data-dir.",
		})
		stdout, stderr, err := invokeStorageCheck(t, binary, dir, "invalid-address", "-storage-check-format=text")
		if err != nil || stdout != storageCheckPassedLine || stderr != "" {
			t.Fatalf("explicit text check = %v, stdout %q, stderr %q", err, stdout, stderr)
		}
		stdout, stderr, err = invokeStorageCheck(t, binary, dir, "invalid-address", "-storage-check-format=xml")
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 2 || stdout != "" || !strings.Contains(stderr, "invalid storage-check-format") {
			t.Fatalf("invalid format check = %v, stdout %q, stderr %q", err, stdout, stderr)
		}
		requireEmptyStorageCheckDir(t, dir)
	})
}

const storageCheckPassedLine = "storage check passed: directory lock, file sync, data directory sync, parent directory sync, atomic replace, renameat2(RENAME_NOREPLACE)\n"

func invokeStorageCheck(t *testing.T, binary, dir, addr string, flags ...string) (string, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	args := append([]string{"-data-dir", dir, "-check-storage", "-addr", addr}, flags...)
	cmd := exec.CommandContext(ctx, binary, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("storage check timed out: %v, stderr %q", ctx.Err(), stderr.String())
	}
	return stdout.String(), stderr.String(), err
}

func expectStorageCheck(t *testing.T, binary, dir, addr string, wantErrors ...string) {
	t.Helper()
	stdout, stderr, err := invokeStorageCheck(t, binary, dir, addr)
	if len(wantErrors) == 0 {
		if err != nil || stdout != storageCheckPassedLine || stderr != "" {
			t.Fatalf("storage check = %v, stdout %q, stderr %q", err, stdout, stderr)
		}
		return
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || stdout != "" {
		t.Fatalf("storage check = %v, stdout %q, stderr %q, want exit 1 and empty stdout", err, stdout, stderr)
	}
	for _, want := range append(wantErrors, dir) {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr %q does not contain %q", stderr, want)
		}
	}
}

func expectJSONStorageCheck(t *testing.T, binary, dir, addr string, failure storageCheckResult) {
	t.Helper()
	stdout, stderr, err := invokeStorageCheck(t, binary, dir, addr, "-storage-check-format=json")
	want := map[string]string{"data_dir": dir, "status": "passed"}
	if failure.Reason != "" {
		want["status"] = "failed"
		want["reason"] = failure.Reason
		want["operation"] = failure.Operation
		want["next_step"] = failure.NextStep
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			t.Fatalf("JSON storage check = %v, stdout %q, stderr %q, want exit 1", err, stdout, stderr)
		}
	} else if err != nil {
		t.Fatalf("JSON storage check = %v, stdout %q, stderr %q, want exit 0", err, stdout, stderr)
	}
	if stderr != "" {
		t.Errorf("JSON storage check stderr = %q, want empty", stderr)
	}
	var got map[string]string
	if err := json.Unmarshal([]byte(stdout), &got); err != nil || !maps.Equal(got, want) {
		t.Fatalf("JSON storage check stdout = %q (%v), want exactly %v", stdout, err, want)
	}
}

func requireEmptyStorageCheckDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("storage check left files in %s: %v", dir, entries)
	}
}
