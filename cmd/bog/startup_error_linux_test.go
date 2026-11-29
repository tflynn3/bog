package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

	"bog/internal/wal"
)

func TestStartupErrorCommand(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	const jsonFlag = "-startup-error-format=json"
	const query = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z&limit=10"
	assertRows := func(t *testing.T, client serviceClient, rows string) {
		t.Helper()
		if got := client.expect(t, http.MethodGet, query, "", http.StatusOK); string(got) != rows {
			t.Fatalf("query = %q, want %q", got, rows)
		}
	}
	start := func(t *testing.T, dir string, addr *net.TCPAddr, client serviceClient) *child {
		t.Helper()
		p := startChild(t, binary, dir, addr.String(), "", jsonFlag)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(t *testing.T, p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("server shutdown: %v: %s", err, p.logs.String())
		}
	}

	t.Run("data directory permissions", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("requires a non-root service user")
		}
		dir := privateDataDir(t)
		addr, client := startupTestAddress(t)
		restore := restrictStartupTestDirectory(t, dir, 0500)
		for _, flags := range [][]string{nil, {"-startup-error-format=text"}} {
			stderr := runFailingStartup(t, binary, dir, client, 1, flags...)
			for _, want := range []string{dir, "prepare bootstrap WAL", "grant the service user write and search access to the data directory"} {
				if !strings.Contains(stderr, want) {
					t.Errorf("startup stderr = %q, want %q", stderr, want)
				}
			}
		}
		stderr := runFailingStartup(t, binary, dir, client, 1, jsonFlag)
		requireStartupJSON(t, stderr, dir, "data_directory_access_denied", "prepare_bootstrap_wal",
			"Grant the service user write and search access to the data directory and retry.")
		requireEmptyStorageCheckDir(t, dir)

		restore()
		p := start(t, dir, addr, client)
		const row = `{"ts":"2026-01-02T00:00:00Z","line":"service=checkout level=INFO request=41 path=/orders"}` + "\n"
		client.expect(t, http.MethodPost, "/ingest", row, http.StatusNoContent)
		assertRows(t, client, row)
		stop(t, p)
	})

	t.Run("full filesystem after preflight", func(t *testing.T) {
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
		addr, client := startupTestAddress(t)
		expectJSONStorageCheck(t, binary, dir, addr.String(), storageCheckResult{})
		fillEventTestDisk(t, filler)
		stderr := runFailingStartup(t, binary, dir, client, 1, jsonFlag)
		requireStartupJSON(t, stderr, dir, "insufficient_space", "prepare_bootstrap_wal",
			"Free space on the data filesystem and retry.")
		requireEmptyStorageCheckDir(t, dir)

		if err := os.Remove(filler); err != nil {
			t.Fatal(err)
		}
		p := start(t, dir, addr, client)
		const row = `{"ts":"2026-01-02T00:00:01Z","line":"192.0.2.41 - - [02/Jan/2026:00:00:01 +0000] \"GET /health HTTP/1.1\" 200 17"}` + "\n"
		client.expect(t, http.MethodPost, "/ingest", row, http.StatusNoContent)
		assertRows(t, client, row)
		stop(t, p)
	})

	t.Run("parent permissions after acknowledged ingest", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("requires a non-root service user")
		}
		dir := privateDataDir(t)
		addr, client := startupTestAddress(t)
		p := start(t, dir, addr, client)
		const row = `{"ts":"2026-01-02T00:00:02Z","line":"Jan 2 00:00:02 node1 sshd[2711]: Failed password for ana from 192.0.2.42 port 41123 ssh2"}` + "\n"
		client.expect(t, http.MethodPost, "/ingest", row, http.StatusNoContent)
		stop(t, p)

		restore := restrictStartupTestDirectory(t, filepath.Dir(dir), 0300)
		stderr := runFailingStartup(t, binary, dir, client, 1, jsonFlag)
		requireStartupJSON(t, stderr, dir, "parent_access_denied", "open_data_directory_parent",
			"Grant the service user read and search access to the parent directory and retry.")
		restore()
		p = start(t, dir, addr, client)
		assertRows(t, client, row)
		stop(t, p)
	})

	for _, tc := range []struct {
		file      string
		mode      os.FileMode
		operation string
		label     string
		nextStep  string
		firstRow  string
		nextRow   string
		crash     bool
	}{
		{
			file:      "bog.wal",
			mode:      0400,
			operation: "open_existing_wal",
			label:     "open existing WAL",
			nextStep:  "Restore owner read and write access on bog.wal, then retry.",
			firstRow:  `{"ts":"2026-01-02T00:00:01Z","line":"checkout INFO request=41 path=/orders created"}` + "\n",
		},
		{
			file:      "bog.commit",
			mode:      0000,
			operation: "open_commit_marker",
			label:     "open commit marker",
			nextStep:  "Restore owner read access on bog.commit, then retry.",
			firstRow:  `{"ts":"2026-01-02T00:00:01Z","line":"scheduler WARN job=72 queue=email attempt=2"}` + "\n",
			nextRow:   `{"ts":"2026-01-02T00:00:02Z","line":"scheduler INFO job=72 queue=email attempt=3 sent"}` + "\n",
			crash:     true,
		},
	} {
		t.Run(tc.file+" permissions after acknowledged ingest", func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip("requires a non-root service user")
			}
			dir := privateDataDir(t)
			addr, client := startupTestAddress(t)
			p := start(t, dir, addr, client)
			client.expect(t, http.MethodPost, "/ingest", tc.firstRow, http.StatusNoContent)
			if tc.crash {
				err := p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
				var exit *exec.ExitError
				if !errors.As(err, &exit) {
					t.Fatalf("server exit = %v, want SIGKILL: %s", err, p.logs.String())
				}
				status, ok := exit.Sys().(syscall.WaitStatus)
				if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
					t.Fatalf("server exit = %v, want SIGKILL: %s", err, p.logs.String())
				}
			} else {
				stop(t, p)
			}

			path := filepath.Join(dir, tc.file)
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			if !tc.crash {
				expectJSONStorageCheck(t, binary, dir, addr.String(), storageCheckResult{})
			}

			l, err := wal.OpenRuntime(dir, func(l *wal.Log) error { return l.OpenOrdinary(nil) })
			if l != nil {
				if err := l.Close(); err != nil {
					t.Error(err)
				}
			}
			var pathErr *os.PathError
			if !errors.Is(err, syscall.EACCES) || !errors.As(err, &pathErr) || pathErr.Op != "openat" || pathErr.Path != tc.file {
				t.Fatalf("ordinary recovery = %v, want openat %s: %v", err, tc.file, syscall.EACCES)
			}

			stderr := runFailingStartup(t, binary, dir, client, 1)
			if !strings.Contains(stderr, dir) {
				t.Errorf("startup stderr = %q, want data directory %q", stderr, dir)
			}
			for _, want := range []string{tc.label, strings.TrimSuffix(tc.nextStep, ".")} {
				if !strings.Contains(strings.ToLower(stderr), strings.ToLower(want)) {
					t.Errorf("startup stderr = %q, want %q", stderr, want)
				}
			}
			stderr = runFailingStartup(t, binary, dir, client, 1, jsonFlag)
			requireStartupJSON(t, stderr, dir, "storage_file_access_denied", tc.operation, tc.nextStep)

			if err := os.Chmod(path, 0600); err != nil {
				t.Fatal(err)
			}
			p = start(t, dir, addr, client)
			if tc.nextRow != "" {
				client.expect(t, http.MethodPost, "/ingest", tc.nextRow, http.StatusNoContent)
			}
			assertRows(t, client, tc.firstRow+tc.nextRow)
			stop(t, p)
		})
	}

	t.Run("invalid format", func(t *testing.T) {
		dir := privateDataDir(t)
		_, client := startupTestAddress(t)
		stderr := runFailingStartup(t, binary, dir, client, 2, "-startup-error-format=xml")
		if !strings.Contains(stderr, "invalid startup-error-format") {
			t.Fatalf("startup stderr = %q, want format error", stderr)
		}
		requireEmptyStorageCheckDir(t, dir)
	})

	t.Run("invalid existing authority", func(t *testing.T) {
		dir := privateDataDir(t)
		_, client := startupTestAddress(t)
		if err := os.WriteFile(filepath.Join(dir, "bog.commit"), []byte("marker"), 0600); err != nil {
			t.Fatal(err)
		}
		stderr := runFailingStartup(t, binary, dir, client, 1, jsonFlag)
		if !strings.Contains(stderr, "commit marker without WAL") || strings.Contains(stderr, "bootstrap") || json.Valid([]byte(stderr)) {
			t.Fatalf("startup stderr = %q, want existing authority error in text", stderr)
		}
	})
}

func startupTestAddress(t *testing.T) (*net.TCPAddr, serviceClient) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().(*net.TCPAddr)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr, newServiceClient(addr.String())
}

func restrictStartupTestDirectory(t *testing.T, dir string, mode os.FileMode) (restore func()) {
	t.Helper()
	if err := os.Chmod(dir, mode); err != nil {
		t.Fatal(err)
	}
	restore = func() {
		if err := os.Chmod(dir, 0700); err != nil {
			t.Errorf("restore %s permissions: %v", dir, err)
		}
	}
	t.Cleanup(restore)
	return restore
}

func runFailingStartup(t *testing.T, binary, dir string, client serviceClient, status int, flags ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.base+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := strings.TrimPrefix(client.base, "http://")
	cmd := exec.CommandContext(ctx, binary, append([]string{"-data-dir", dir, "-addr", addr}, flags...)...)
	cmd.WaitDelay = 2 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	probeRefused := func() error {
		resp, err := client.http.Do(req)
		if resp != nil {
			return errors.Join(fmt.Errorf("health probe got HTTP %s", resp.Status), resp.Body.Close(), err)
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			return fmt.Errorf("health probe = %v, want connection refusal", err)
		}
		return nil
	}
	for {
		if err := probeRefused(); err != nil && ctx.Err() == nil {
			t.Error(err)
			cancel()
		}
		select {
		case err := <-done:
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != status || stdout.Len() != 0 {
				t.Fatalf("startup = %v (%v), stdout %q, stderr %q, want exit %d and empty stdout", err, ctx.Err(), stdout.String(), stderr.String(), status)
			}
			if err := probeRefused(); err != nil {
				t.Fatalf("after startup exit: %v", err)
			}
			return stderr.String()
		case <-tick.C:
		case <-ctx.Done():
			select {
			case err := <-done:
				t.Fatalf("startup canceled: %v, exit %v, stderr %q", ctx.Err(), err, stderr.String())
			case <-time.After(2 * time.Second):
				t.Fatalf("startup did not reap within 2s of cancellation: %v", ctx.Err())
			}
		}
	}
}

func requireStartupJSON(t *testing.T, stderr, dir, reason, operation, step string) {
	t.Helper()
	want := map[string]string{
		"data_dir": dir, "status": "failed", "reason": reason, "operation": operation, "next_step": step,
	}
	var got map[string]string
	if err := json.Unmarshal([]byte(stderr), &got); err != nil || !maps.Equal(got, want) ||
		!strings.HasSuffix(stderr, "\n") || strings.Count(stderr, "\n") != 1 {
		t.Fatalf("startup stderr = %q (%v), want exactly one JSON line with %v", stderr, err, want)
	}
}

type startupErrorWriter struct{}

func (startupErrorWriter) Write([]byte) (int, error) { return 0, syscall.EIO }

func TestStartupErrorReportingPreservesWriteErrors(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), `missing "directory"`)
	_, cause := wal.OpenRuntime(dir, nil)
	err := &startupStorageError{dir: dir, err: cause}
	var pathErr *os.PathError
	if !errors.Is(err, os.ErrNotExist) || !errors.As(err, &pathErr) {
		t.Fatalf("startup error = %v, want missing directory path error", err)
	}
	for _, asJSON := range []bool{false, true} {
		if err := reportRunError(startupErrorWriter{}, err, asJSON); !errors.Is(err, syscall.EIO) {
			t.Errorf("report (json=%t) = %v, want writer failure", asJSON, err)
		}
	}
	var out bytes.Buffer
	if err := reportRunError(&out, err, true); err != nil {
		t.Fatal(err)
	}
	requireStartupJSON(t, out.String(), dir, "data_directory_not_found", "open_data_directory",
		"Create the service-owned data directory or correct -data-dir.")
}
