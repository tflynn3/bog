package main

import (
	"bytes"
	"context"
	"errors"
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
		expectStorageCheck(t, binary, other, addr.String())
		requireEmptyStorageCheckDir(t, other)
		client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
		stop(p)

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
			name      string
			parent    bool
			mode      os.FileMode
			operation string
			guidance  string
		}{
			{"parent execute and write only", true, 0300, "open data directory parent", "grant the service user read and search access to the parent directory"},
			{"data read and execute only", false, 0500, "write data directory", "grant the service user write and search access to the data directory"},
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
				expectStorageCheck(t, binary, dir, "invalid-address", tc.operation, tc.guidance)
				if err := os.Chmod(path, 0700); err != nil {
					t.Fatal(err)
				}
				requireEmptyStorageCheckDir(t, dir)
				expectStorageCheck(t, binary, dir, "invalid-address")
				requireEmptyStorageCheckDir(t, dir)
			})
		}
	})
}

func expectStorageCheck(t *testing.T, binary, dir, addr string, wantErrors ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-data-dir", dir, "-check-storage", "-addr", addr)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("storage check timed out: %v, stderr %q", ctx.Err(), stderr.String())
	}
	if len(wantErrors) == 0 {
		const want = "storage check passed: directory lock, file sync, data directory sync, parent directory sync, atomic replace, renameat2(RENAME_NOREPLACE)\n"
		if err != nil || stdout.String() != want || stderr.Len() != 0 {
			t.Fatalf("storage check = %v, stdout %q, stderr %q", err, stdout.String(), stderr.String())
		}
		return
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || stdout.Len() != 0 {
		t.Fatalf("storage check = %v, stdout %q, stderr %q, want exit 1 and empty stdout", err, stdout.String(), stderr.String())
	}
	for _, want := range append(wantErrors, dir) {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr %q does not contain %q", stderr.String(), want)
		}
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
