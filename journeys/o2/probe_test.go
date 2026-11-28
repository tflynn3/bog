package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestOptions(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, tc := range []struct {
		name string
		args []string
		ok   bool
	}{
		{"full revision", []string{"-bog", "./bog", "-candidate", sha}, true},
		{"missing binary", []string{"-candidate", sha}, false},
		{"short revision", []string{"-bog", "./bog", "-candidate", sha[:8]}, false},
		{"uppercase revision", []string{"-bog", "./bog", "-candidate", strings.ToUpper(sha)}, false},
		{"non-hex revision", []string{"-bog", "./bog", "-candidate", strings.Repeat("z", 40)}, false},
		{"positional argument", []string{"-bog", "./bog", "-candidate", sha, "extra"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := parseOptions(tc.args)
			if (err == nil) != tc.ok {
				t.Fatalf("parseOptions(%v) = %+v, %v", tc.args, opts, err)
			}
		})
	}
}

func TestHTTPPage(t *testing.T) {
	page := `<!doctype html><title>Bog</title><section id="live-tail"></section>`
	for _, tc := range []struct {
		name, mediaType, body, wantError string
		code                             int
	}{
		{"embedded page", "text/html; charset=utf-8", page, "", 200},
		{"redirect", "text/html", page, "got 302", 302},
		{"wrong media type", "text/plain", page, "expected text/html", 200},
		{"unrelated HTML", "text/html", "<title>Offline</title>", "expected the embedded Bog page", 200},
		{"oversize", "text/html", strings.Repeat("x", maxResponse+1), "response exceeds", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", tc.mediaType)
				w.Header().Set("Location", "/redirected")
				w.WriteHeader(tc.code)
				if _, err := io.WriteString(w, tc.body); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(srv.Close)
			client := srv.Client()
			client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := (httpProbe{client, srv.URL}).page(ctx)
			if tc.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("page error %v, want %q", err, tc.wantError)
			}
		})
	}
}

func TestIngestFixtures(t *testing.T) {
	duplicate := fixture("08", "INFO deploy id=42")
	for _, tc := range []struct {
		name, body string
		rows       []row
		reject     bool
	}{
		{"seed", "{\"ts\":\"2026-01-02T00:00:09Z\",\"line\":\"INFO already stored\"}\n",
			[]row{fixture("09", "INFO already stored")}, false},
		{"duplicates", strings.Repeat("{\"ts\":\"2026-01-02T00:00:08Z\",\"line\":\"INFO deploy id=42\"}\n", 2),
			[]row{duplicate, duplicate}, false},
		{"atomic rejection", "{\"ts\":\"2026-01-02T00:00:08Z\",\"line\":\"ERR rejected\"}\n{}\n",
			[]row{fixture("08", "ERR rejected")}, true},
		{"older timestamp", "{\"ts\":\"2026-01-02T00:00:07Z\",\"line\":\"GET /ready from 192.0.2.9\"}\n",
			[]row{fixture("07", "GET /ready from 192.0.2.9")}, false},
		{"literal text", "{\"ts\":\"2026-01-02T00:00:06Z\",\"line\":\"  ERR <b>edge</b> \\\"é\\\" & literal  \"}\n",
			[]row{fixture("06", `  ERR <b>edge</b> "é" & literal  `)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				if r.Method != "POST" || r.URL.Path != "/ingest" || r.Header.Get("Content-Type") != "application/x-ndjson" {
					t.Errorf("unexpected request %s %s: %v", r.Method, r.URL.Path, r.Header)
				}
				if string(data) != tc.body {
					t.Errorf("body %q, want %q", data, tc.body)
				}
				if tc.reject {
					w.WriteHeader(http.StatusBadRequest)
				} else {
					w.WriteHeader(http.StatusNoContent)
				}
			}))
			t.Cleanup(srv.Close)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := (httpProbe{srv.Client(), srv.URL}).ingest(ctx, tc.rows, tc.reject); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLiveSnapshot(t *testing.T) {
	dup := fixture("08", "INFO deploy id=42")
	raw := fixture("07", "  <b>raw</b> é  ")
	rows := []row{dup, dup, raw}
	for _, tc := range []struct {
		name   string
		status string
		rows   []row
		count  int
		markup bool
		match  bool
	}{
		{"append order", "Live", rows, 3, false, true},
		{"wrong state", "Disconnected", rows, 3, false, false},
		{"older timestamp first", "Live", []row{raw, dup, dup}, 3, false, false},
		{"deduplicated", "Live", []row{dup, raw}, 2, false, false},
		{"trimmed", "Live", []row{dup, dup, fixture("07", strings.TrimSpace(raw.Line))}, 3, false, false},
		{"wrong timestamp", "Live", []row{dup, dup, fixture("08", raw.Line)}, 3, false, false},
		{"markup", "Live", rows, 3, true, false},
		{"additional rows", "Live", rows, 9, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := liveSnapshot{tc.status, slices.Clone(tc.rows), tc.count, tc.markup}
			if s.matches("Live", rows) != tc.match {
				t.Fatalf("unexpected match for %+v", s)
			}
		})
	}
}

func TestChildShutdown(t *testing.T) {
	for _, tc := range []struct {
		name, trap string
		clean      bool
	}{
		{"clean SIGTERM", "exit 0", true},
		{"nonzero SIGTERM", "exit 7", false},
		{"ignored SIGTERM", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ready := filepath.Join(dir, "ready")
			// A pipe holds the shell in a builtin read without spawning another process.
			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := writer.Close(); err != nil {
					t.Error(err)
				}
			}()
			cmd := exec.Command("sh", "-c", `trap "$1" TERM; printf ready > "$2"; read -r line`, "test-child", tc.trap, ready)
			cmd.Stdin = reader
			p, err := startChild(cmd, filepath.Join(dir, "stderr"))
			if p != nil {
				t.Cleanup(func() {
					if err := p.stop(stepLimit, false); err != nil {
						t.Error(err)
					}
				})
			}
			if err := errors.Join(err, reader.Close()); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := poll(ctx, func() (bool, error) {
				data, err := os.ReadFile(ready)
				return string(data) == "ready", err
			}); err != nil {
				t.Fatal(err)
			}
			grace := time.Second
			if tc.trap == "" {
				grace = 25 * time.Millisecond
			}
			err = p.stop(grace, true)
			if (err == nil) != tc.clean || !p.exited() {
				t.Fatalf("stop = %v, want clean=%t and reaped", err, tc.clean)
			}
			if tc.trap == "" {
				var wait *exec.ExitError
				if !errors.As(p.err, &wait) || wait.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("wait = %v, want SIGKILL", p.err)
				}
			}
		})
	}
}

func TestExitedLeaderClosesDescendantPipe(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	})
	// The parent's exit must close the inherited pipe even though the
	// subprocess would otherwise keep running.
	cmd := exec.Command("sh", "-c",
		`sh -c 'trap "" TERM; printf ready; exec sleep 5' & exit 0`)
	cmd.Stdout = writer
	p, err := startChild(cmd, filepath.Join(t.TempDir(), "stderr"))
	if err := errors.Join(err, writer.Close()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
		if err := errors.Join(p.err, p.cleanupErr); err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("parent was not reaped")
	}
	if err := reader.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatalf("descendant still holds the pipe: %v", err)
	}
}
