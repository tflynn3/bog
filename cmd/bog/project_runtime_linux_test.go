//go:build linux

package main

import (
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/wal"
)

func TestProjectServingRestart(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	configPath := writeProjectFixture(t, validProjectFixture, 0600)
	dir := privateDataDir(t)
	address, client := startupTestAddress(t)
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, dir, address.String(), "", "-project-config", configPath)
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
			select {
			case err := <-p.done:
				p.reaped = true
				t.Fatalf("startup: %v: %s", err, p.logs.String())
			case <-time.After(10 * time.Millisecond):
			}
			resp, err := client.http.Get(client.base + "/healthz")
			if err == nil {
				body := serviceResponse(t, resp)
				if resp.StatusCode != http.StatusOK || len(body) != 0 {
					t.Fatalf("healthz = %d %q", resp.StatusCode, body)
				}
				return p
			}
		}
		t.Fatal("shared listener did not start")
		return nil
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("shutdown: %v: %s", err, p.logs.String())
		}
	}

	request := func(method, path, account, body string, status int) (http.Header, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if account != "" {
			password := map[string]string{
				"svc": "fixture-secret", "ops": "fixture-ops", "reader": "fixture-reader",
				"other": "fixture-other", "exporter": "fixture-export", "bad": "wrong-password",
			}[account]
			if account == "bad" {
				account = "svc"
			}
			req.SetBasicAuth(account, password)
		}
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		got := string(serviceResponse(t, resp))
		if resp.StatusCode != status {
			t.Fatalf("%s %s = %d %q, want %d", method, path, resp.StatusCode, got, status)
		}
		return resp.Header, got
	}
	p := start()
	assertProjectLocks(t, dir, true)
	projectA := "/projects/a"
	projectB := "/projects/b"
	const first = "{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"level=info café 雪\"}\n"
	const escaped = `{"ts":"2026-01-02T00:00:02Z","line":"escaped \u00e9 & \"ok\""}` + "\n"
	const second = "{\"ts\":\"2026-01-02T00:00:02Z\",\"line\":\"escaped é \\u0026 \\\"ok\\\"\"}\n"
	const other = "{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"kernel: eth0 link up\"}\n"
	request("POST", projectA+"/ingest", "svc", first+escaped, 204)
	request("POST", projectB+"/ingest", "ops", other, 204)
	request("GET", "/", "", "", 401)
	options, err := http.NewRequestWithContext(t.Context(), http.MethodOptions, client.base, nil)
	if err != nil {
		t.Fatal(err)
	}
	options.URL.Path = "*"
	resp, err := client.http.Do(options)
	if err != nil {
		t.Fatal(err)
	}
	if got := serviceResponse(t, resp); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("OPTIONS * = %d %q, want challenge", resp.StatusCode, got)
	}
	for _, account := range []string{"", "bad"} {
		headers, _ := request("POST", projectA+"/ingest", account, "malformed", 401)
		if !strings.HasPrefix(headers.Get("WWW-Authenticate"), "Basic ") {
			t.Fatal("missing Basic authentication challenge")
		}
	}
	for _, test := range []struct{ method, path, account, body string }{
		{"POST", projectB + "/ingest", "svc", first},
		{"POST", projectA + "/ingest", "reader", "malformed"},
		{"POST", "/projects/missing/ingest", "svc", "malformed"},
		{"GET", projectA + "/query", "svc", ""},
		{"DELETE", projectA + "/query?cursor=bad", "svc", ""},
		{"POST", projectA + "/query", "svc", ""},
		{"GET", projectA + "/events", "svc", ""},
		{"GET", projectA + "/tail", "svc", ""},
		{"GET", projectA + "/timeline", "svc", ""},
		{"GET", projectA + "/timeline/watch", "svc", ""},
		{"GET", projectA + "/export", "reader", ""},
		{"POST", projectA + "/timeline/report", "reader", "malformed"},
		{"GET", projectA + "/query", "exporter", ""},
	} {
		h, body := request(test.method, test.path, test.account, test.body, 403)
		if body != "forbidden\n" || h.Get("Bog-Next-Cursor") != "" || h.Get("Allow") != "" {
			t.Fatalf("unexpected denial for %s: %q %v", test.path, body, h)
		}
	}
	request("GET", projectA+"/export", "exporter", "", 404)
	request("GET", projectA+"/events", "reader", "", 404)
	for _, path := range []string{
		"/", "/query", "/events", "/tail", "/timeline", "/timeline/watch", "/statusz", "/ready", "/checkpointz", "/metrics",
		projectA + "/query/", projectA + "//query", "/projects/%61/query", "/projects/a%2Fb/query", "/projects/a/../a/query",
	} {
		request("GET", path, "reader", "", 404)
	}
	for _, path := range []string{"/ingest", "/timeline/report", "/backups"} {
		request("POST", path, "svc", first, 404)
	}
	h, _ := request("POST", projectA+"/query", "reader", "", 405)
	if h.Get("Allow") != "GET, DELETE" {
		t.Fatalf("query allowed methods: %q", h.Get("Allow"))
	}
	_, got := request("DELETE", projectA+"/query", "reader", "", 400)
	if got != "invalid cursor\n" {
		t.Fatalf("cursorless DELETE: %q", got)
	}

	query := "/query?" + volumeBounds
	open := func() string {
		t.Helper()
		h, got := request("GET", projectA+query+"&page=1&limit=1", "reader", "", 200)
		token := h.Get("Bog-Next-Cursor")
		if got != first || token == "" {
			t.Fatalf("opening page = %q with cursor %v", got, token != "")
		}
		return token
	}
	token := open()
	for _, test := range []struct{ project, account string }{{projectA, "other"}, {projectB, "reader"}} {
		for _, method := range []string{"GET", "DELETE"} {
			h, got := request(method, test.project+query+"&limit=1&cursor="+token, test.account, "", 400)
			if got != "invalid cursor\n" || h.Get("Bog-Next-Cursor") != "" {
				t.Fatalf("foreign cursor %s = %q %v", method, got, h)
			}
		}
	}
	resume := projectA + query + "&limit=1&cursor=" + token
	h, got = request("GET", resume, "reader", "", 200)
	if got != second || h.Get("Bog-Next-Cursor") != "" {
		t.Fatalf("terminal page = %q %v", got, h)
	}
	request("DELETE", resume, "reader", "", 204)
	request("GET", resume, "reader", "", 410)
	// Leave a capture live so SIGTERM must clean it up before unlocking storage.
	token = open()
	stop(p)
	assertProjectLocks(t, dir, false)

	p = start()
	for _, test := range []struct{ path, want string }{{projectA, first + second}, {projectB, other}} {
		_, got := request("GET", test.path+query, "reader", "", 200)
		if got != test.want {
			t.Fatalf("%s replay = %q, want %q", test.path, got, test.want)
		}
	}
	request("GET", projectA+query+"&limit=1&cursor="+token, "reader", "", 400)
	stop(p)
	assertProjectLocks(t, dir, false)
}

func assertProjectLocks(t *testing.T, root string, locked bool) {
	t.Helper()
	for _, path := range []string{root, filepath.Join(root, projectDirectory, "a"), filepath.Join(root, projectDirectory, "b")} {
		owner, err := wal.LockDirectory(path)
		if locked && !errors.Is(err, syscall.EWOULDBLOCK) {
			if owner != nil {
				err = errors.Join(err, owner.Close())
			}
			t.Fatalf("expected locked directory %q, got %v", path, err)
		}
		if !locked {
			if err != nil {
				t.Fatal(err)
			}
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestProjectStartupRefusalsReleaseOwners(t *testing.T) {
	configPath := writeProjectFixture(t, validProjectFixture, 0600)
	t.Run("invalid config is validated before storage or bind", func(t *testing.T) {
		root := privateDataDir(t)
		bad := strings.Replace(validProjectFixture, `"a":["send"]`, `"missing":["send"]`, 1)
		addr, _ := startupTestAddress(t)
		cfg, err := parseFlags([]string{"-project-config", writeProjectFixture(t, bad, 0600), "-data-dir", root, "-addr", addr.String()}, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if err := serveProjects(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "undeclared project") {
			t.Fatalf("invalid grants: %v", err)
		}
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 0 {
			t.Fatalf("invalid config changed storage: %v %v", entries, err)
		}
	})
	t.Run("partially opened projects are released", func(t *testing.T) {
		root := privateDataDir(t)
		outside := privateDataDir(t)
		namespace := filepath.Join(root, projectDirectory)
		if err := os.Mkdir(namespace, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(namespace, "b")); err != nil {
			t.Fatal(err)
		}
		if _, err := openProjectStorage(t.Context(), root, []string{"a", "b"}); err == nil {
			t.Fatal("project storage followed a directory symlink")
		}
		entries, err := os.ReadDir(outside)
		if err != nil || len(entries) != 0 {
			t.Fatalf("outside directory changed: %v %v", entries, err)
		}
		if err := os.Remove(filepath.Join(namespace, "b")); err != nil {
			t.Fatal(err)
		}
		s, err := openProjectStorage(t.Context(), root, []string{"a", "b"})
		if err != nil {
			t.Fatalf("start again after correcting path: %v", err)
		}
		if err := boundedShutdown(s.close); err != nil {
			t.Fatal(err)
		}
		assertProjectLocks(t, root, false)
	})
	t.Run("listen failure drains all owners", func(t *testing.T) {
		root := privateDataDir(t)
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := listener.Close(); err != nil {
				t.Error(err)
			}
		})
		cfg, err := parseFlags([]string{"-project-config", configPath, "-data-dir", root, "-addr", listener.Addr().String()}, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if err := serveProjects(t.Context(), cfg); !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("expected bind failure, got %v", err)
		}
		assertProjectLocks(t, root, false)
	})
	t.Run("standalone history is left intact", func(t *testing.T) {
		root := privateDataDir(t)
		path := filepath.Join(root, "bog.wal")
		if err := os.WriteFile(path, []byte("standalone sentinel"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := openProjectStorage(t.Context(), root, []string{"a", "b"}); err == nil || !strings.Contains(err.Error(), "standalone storage") {
			t.Fatalf("expected standalone refusal, got %v", err)
		}
		data, err := os.ReadFile(path)
		if err != nil || string(data) != "standalone sentinel" {
			t.Fatalf("standalone WAL changed: %q %v", data, err)
		}
		if _, err := os.Stat(filepath.Join(root, projectDirectory)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("project namespace created: %v", err)
		}
	})
}

func TestProjectListenerConnectionLimit(t *testing.T) {
	base, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := limitHTTPConnections(base, 1)
	t.Cleanup(func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})
	dial := func() {
		t.Helper()
		client, err := net.DialTimeout("tcp4", base.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := client.Close(); err != nil {
				t.Error(err)
			}
		})
	}

	type acceptResult struct {
		conn net.Conn
		err  error
	}
	accept := func() <-chan acceptResult {
		out := make(chan acceptResult, 1)
		go func() {
			conn, err := listener.Accept()
			out <- acceptResult{conn, err}
		}()
		return out
	}
	wait := func(out <-chan acceptResult) acceptResult {
		t.Helper()
		select {
		case result := <-out:
			return result
		case <-time.After(time.Second):
			t.Fatal("listener did not finish Accept")
			return acceptResult{}
		}
	}
	closeConn := func(conn net.Conn) {
		t.Helper()
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}

	dial()
	first := wait(accept())
	if first.err != nil {
		t.Fatal(first.err)
	}
	t.Cleanup(func() { closeConn(first.conn) })
	dial()
	second := accept()
	select {
	case result := <-second:
		if result.conn != nil {
			closeConn(result.conn)
		}
		t.Fatalf("accepted while the first connection still holds its slot: %v", result.err)
	case <-time.After(25 * time.Millisecond):
	}
	closeConn(first.conn)
	next := wait(second)
	if next.err != nil {
		t.Fatal(next.err)
	}
	t.Cleanup(func() { closeConn(next.conn) })
	waiting := accept()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if result := wait(waiting); !errors.Is(result.err, net.ErrClosed) {
		if result.conn != nil {
			closeConn(result.conn)
		}
		t.Fatalf("closed listener returned %v", result.err)
	}
}
