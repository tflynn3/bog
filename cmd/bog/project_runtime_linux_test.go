//go:build linux

package main

import (
	"bufio"
	"encoding/json"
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

	"bog/internal/httpapi"
	"bog/internal/store"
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

	newRequest := func(method, path, account, body string) *http.Request {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if account != "" {
			password := map[string]string{
				"svc": "fixture-secret", "ops": "fixture-ops", "reader": "fixture-reader",
				"other": "fixture-other", "exporter": "fixture-export", "bad": "wrong-password",
				"monitor": "fixture-monitor",
			}[account]
			if account == "bad" {
				account = "svc"
			}
			req.SetBasicAuth(account, password)
		}
		return req
	}
	readResponse := func(req *http.Request, status int) (http.Header, string) {
		t.Helper()
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", req.Method, req.URL.Path, err)
		}
		got := string(serviceResponse(t, resp))
		if resp.StatusCode != status {
			t.Fatalf("%s %s = %d %q, want %d", req.Method, req.URL.Path, resp.StatusCode, got, status)
		}
		return resp.Header, got
	}
	request := func(method, path, account, body string, status int) (http.Header, string) {
		t.Helper()
		return readResponse(newRequest(method, path, account, body), status)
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
	for _, tc := range []struct{ account, want, absent string }{
		{"reader", `href="/projects/a/"`, ""},
		{"other", `href="/projects/a/"`, `href="/projects/b/"`},
		{"svc", "No projects available", `href="/projects/`},
		{"exporter", "No projects available", `href="/projects/`},
	} {
		h, body := request("GET", "/", tc.account, "", 200)
		if h.Get("Cache-Control") != "no-store" || strings.Contains(body, "Installation status") ||
			!strings.Contains(body, tc.want) || tc.absent != "" && strings.Contains(body, tc.absent) {
			t.Fatalf("project list for %s: %v %s", tc.account, h, body)
		}
		if tc.account == "reader" && strings.Index(body, `href="/projects/b/"`) <= strings.Index(body, tc.want) {
			t.Fatalf("project list is missing b after a: %s", body)
		}
	}
	_, workspace := request("GET", projectA+"/", "reader", "", 200)
	if !strings.Contains(workspace, "Search history") || !strings.Contains(workspace, "Incident timeline") {
		t.Fatalf("workspace did not serve the browser page: %s", workspace)
	}
	for _, path := range []string{"/ui/search.js", "/ui/events.js", "/ui/style.css", "/ui/live.js", "/ui/timeline-watch.js"} {
		request("GET", path, "", "", 401)
		_, body := request("GET", path, "reader", "", 200)
		if body == "" {
			t.Fatalf("empty embedded asset at %s", path)
		}
	}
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
		{"GET", projectB + "/", "other", ""},
		{"POST", projectB + "/", "other", "malformed"},
		{"POST", "/projects/unknown/", "reader", ""},
		{"GET", projectA + "/events", "svc", ""},
		{"POST", projectB + "/events?%zz", "other", ""},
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
	request("GET", projectA+"/export", "exporter", "", 400)
	request("GET", projectA+"/events", "reader", "", 400)
	for _, path := range []string{
		"/query", "/events", "/tail", "/timeline", "/timeline/watch", "/export", "/ready", "/checkpointz", "/metrics", "/statusz/",
		projectA + "/query/", projectA + "//query", "/projects/%61/query", "/projects/a%2Fb/query", "/projects/a/../a/query",
		projectA, projectA + "//", "/projects/%61/", projectA + "/ui/search.js", "/ui/%73earch.js", "/ui/search.js/",
	} {
		request("GET", path, "reader", "", 404)
	}
	for _, account := range []string{"", "bad"} {
		h, _ := request("GET", "/statusz", account, "", 401)
		if h.Get("WWW-Authenticate") != `Basic realm="Bog", charset="UTF-8"` {
			t.Fatalf("status challenge = %v", h)
		}
	}
	request("GET", "/statusz", "reader", "", 403)
	request("GET", "/statusz", "svc", "", 403)
	request("GET", projectB+"/query?"+volumeBounds, "monitor", "", 403)
	statusHeaders, _ := request("POST", "/statusz", "monitor", "", 405)
	if statusHeaders.Get("Allow") != "GET" {
		t.Fatalf("status allowed methods = %v", statusHeaders)
	}
	headers, snapshot := request("GET", "/statusz", "monitor", "", 200)
	requireInstallationStatus(t, headers, []byte(snapshot), httpapi.WriteReady, httpapi.EventSearchReady)
	headers, page := request("GET", "/", "monitor", "", 200)
	if !strings.Contains(page, "No projects available.") || strings.Contains(page, `href="/projects/`) {
		t.Fatalf("monitor project list: %s", page)
	}
	requireInstallationPage(t, headers, []byte(page), "Ready", "Ready")
	for _, path := range []string{"/ingest", "/timeline/report", "/backups"} {
		request("POST", path, "svc", first, 404)
	}
	for _, tc := range []struct{ path, allow string }{
		{"/", "GET"},
		{projectA + "/", "GET, HEAD"},
		{projectA + "/query", "GET, DELETE"},
		{projectA + "/events", "GET"},
		{projectA + "/tail", "GET"},
		{projectA + "/timeline", "GET"},
		{projectA + "/timeline/watch", "GET, DELETE"},
	} {
		headers, _ := request("POST", tc.path, "reader", "", 405)
		if headers.Get("Allow") != tc.allow {
			t.Fatalf("allowed methods for %s = %q, want %q", tc.path, headers.Get("Allow"), tc.allow)
		}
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
	h, got := request("GET", resume, "reader", "", 200)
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

	const sshA = "Jan 2 00:00:01 edge-a sshd[41]: Accepted password for ana from 192.0.2.7 port 4022 ssh2"
	const sshB = "Jan 2 00:00:01 edge-b sshd[41]: Accepted password for ana from 192.0.2.8 port 4022 ssh2"
	const contextA = "app=db context=A2"
	const updateA = "app=worker user=ana id=A3"
	appendLine := func(project, account, ts, line string) {
		t.Helper()
		when, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			t.Fatal(err)
		}
		request("POST", project+"/ingest", account, volumePayload(t, store.Row{TS: when, Line: line}), 204)
	}
	appendLine(projectA, "svc", "2026-01-02T00:00:03Z", sshA)
	appendLine(projectA, "svc", "2026-01-02T00:00:04Z", contextA)
	appendLine(projectB, "ops", "2026-01-02T00:00:03Z", sshB)
	_, events := request("GET", projectA+"/events?"+volumeBounds+"&class_uid=3002&user.name=ana", "reader", "", 200)
	var event struct {
		Line  string
		Event struct {
			ClassUID int `json:"class_uid"`
		}
	}
	if err := json.Unmarshal([]byte(events), &event); err != nil || event.Line != sshA || event.Event.ClassUID != 3002 {
		t.Fatalf("project event search: %q, %v", events, err)
	}

	const watchToken = "Bog-Timeline-Watch"
	const watchRevision = "Bog-Timeline-Revision"
	const filter = "?start=2026-01-02T00:00:00Z&key=user&value=ana"
	watchPath := projectA + "/timeline/watch"
	h, baseline := request("GET", projectA+"/timeline"+filter, "reader", "", 200)
	watchID := h.Get(watchToken)
	if watchID == "" || h.Get(watchRevision) != "0" ||
		h.Get("Server-Timing") != `bog-timeline-watch;desc="`+watchID+`"` ||
		strings.Count(baseline, `class="timeline-match"`) != 1 || !strings.Contains(baseline, sshA) ||
		!strings.Contains(baseline, contextA) || strings.Contains(baseline, sshB) {
		t.Fatalf("project timeline: %v %s", h, baseline)
	}

	watchRequest := func(method, path, account, id, rev string) *http.Request {
		t.Helper()
		r := newRequest(method, path, account, "")
		r.Header.Set(watchToken, id)
		r.Header.Set(watchRevision, rev)
		return r
	}
	appendLine(projectA, "svc", "2026-01-02T00:00:05Z", updateA)
	revision, refreshed := "0", ""
	for i := 0; i < 12; i++ {
		res, err := client.http.Do(watchRequest("GET", watchPath+filter, "reader", watchID, revision))
		if err != nil {
			t.Fatal(err)
		}
		body := string(serviceResponse(t, res))
		if res.Header.Get(watchToken) != watchID || res.Header.Get(watchRevision) == "" {
			t.Fatalf("Watch did not preserve its token: %d %v %s", res.StatusCode, res.Header, body)
		}
		revision = res.Header.Get(watchRevision)
		if res.StatusCode == http.StatusOK {
			refreshed = body
			break
		}
		if res.StatusCode != http.StatusAccepted || revision != "0" || body != "" {
			t.Fatalf("invalid Watch stage: %d %v %s", res.StatusCode, res.Header, body)
		}
	}
	if revision != "1" || strings.Count(refreshed, `class="timeline-match"`) != 2 ||
		!strings.Contains(refreshed, sshA) || !strings.Contains(refreshed, contextA) || strings.Contains(refreshed, sshB) ||
		strings.Index(refreshed, updateA) <= strings.Index(refreshed, sshA) {
		t.Fatalf("unexpected Watch revision %q: %s", revision, refreshed)
	}
	for _, method := range []string{"GET", "DELETE"} {
		for _, tc := range []struct {
			path, account, id, body string
			status                  int
		}{
			{watchPath + filter, "other", watchID, "invalid cursor\n", 400},
			{projectB + "/timeline/watch" + filter, "reader", watchID, "invalid cursor\n", 400},
			{watchPath + filter, "reader", token, "invalid cursor\n", 400},
			{watchPath + strings.ReplaceAll(filter, "ana", "else"), "reader", watchID, "invalid cursor\n", 400},
			{watchPath + "?%zz", "exporter", watchID, "forbidden\n", 403},
			{"/projects/unknown/timeline/watch?%zz", "reader", watchID, "forbidden\n", 403},
		} {
			headers, body := readResponse(watchRequest(method, tc.path, tc.account, tc.id, revision), tc.status)
			if body != tc.body || headers.Get(watchToken) != "" || headers.Get(watchRevision) != "" || headers.Get("Server-Timing") != "" {
				t.Fatalf("%s %s as %s: %v %q", method, tc.path, tc.account, headers, body)
			}
		}
	}
	h, replay := readResponse(watchRequest("GET", watchPath+filter, "reader", watchID, "0"), 200)
	if replay != refreshed || h.Get(watchToken) != watchID || h.Get(watchRevision) != revision {
		t.Fatalf("Watch did not replay its committed revision: %v %s", h, replay)
	}
	readResponse(watchRequest("DELETE", watchPath+filter, "reader", watchID, ""), 204)
	readResponse(watchRequest("GET", watchPath+filter, "reader", watchID, revision), 410)
	h, _ = request("GET", watchPath+filter, "reader", "", 202)
	rebuilt := h.Get(watchToken)
	if rebuilt == "" || rebuilt == watchID || h.Get(watchRevision) != "0" {
		t.Fatalf("Watch rebuild did not issue a fresh token: %v", h)
	}
	readResponse(watchRequest("GET", watchPath+filter, "other", rebuilt, "0"), 400)
	readResponse(watchRequest("DELETE", watchPath+filter, "reader", rebuilt, ""), 204)

	// Keep the stream open through SIGTERM. With no cancellation of the
	// subscription, the listener would wait for this client to disconnect.
	tailClient := *client.http
	tailClient.Timeout = 10 * time.Second
	tail, err := tailClient.Do(newRequest("GET", projectA+"/tail", "reader", ""))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tail.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if tail.StatusCode != http.StatusOK || tail.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("live response = %d %v", tail.StatusCode, tail.Header)
	}
	stream := bufio.NewReader(tail.Body)
	for _, want := range []string{"event: ready\n", "data: {}\n", "\n"} {
		if got, err := stream.ReadString('\n'); err != nil || got != want {
			t.Fatalf("live handshake: got %q, want %q (%v)", got, want, err)
		}
	}
	const liveTime = "2026-01-02T00:00:06Z"
	appendLine(projectB, "ops", liveTime, "live-b")
	appendLine(projectA, "svc", liveTime, "live-a")
	data, err := stream.ReadString('\n')
	if err != nil || !strings.HasPrefix(data, "data: ") {
		t.Fatalf("live event frame: %q (%v)", data, err)
	}
	var row store.Row
	if err := json.Unmarshal([]byte(strings.TrimPrefix(data, "data: ")), &row); err != nil ||
		row.Line != "live-a" || row.TS.Format(time.RFC3339) != liveTime {
		t.Fatalf("unexpected live row: %q (%v)", data, err)
	}
	stop(p)
	if rest, err := io.ReadAll(stream); err != nil || string(rest) != "\n" {
		t.Fatalf("live stream did not end cleanly after SIGTERM: %q (%v)", rest, err)
	}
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

func TestProjectFollowerRecoveryAndIsolation(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	dir := privateDataDir(t)
	sourceDir := t.TempDir()
	paths := []string{filepath.Join(sourceDir, "a.log"), filepath.Join(sourceDir, "b.log")}
	for i, path := range paths {
		if err := os.WriteFile(path, []byte("2026-01-02T00:00:01Z "+string(rune('a'+i))+" first\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	opts, err := json.Marshal(map[string]any{"a": map[string]any{"follow_files": []string{paths[0]}}, "b": map[string]any{"follow_files": []string{paths[1]}}})
	if err != nil {
		t.Fatal(err)
	}
	configPath := writeProjectFixture(t, strings.Replace(validProjectFixture, `"projects":`, `"project_options":`+string(opts)+`,"projects":`, 1), 0600)
	address, client := startupTestAddress(t)
	start := func() *child {
		p := startChild(t, binary, dir, address.String(), "", "-project-config", configPath)
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			select {
			case err := <-p.done:
				p.reaped = true
				t.Fatalf("startup: %v %s", err, p.logs.String())
			default:
			}
			resp, err := client.http.Get(client.base + "/healthz")
			if err == nil {
				serviceResponse(t, resp)
				if resp.StatusCode == 200 {
					return p
				}
			}
		}
		t.Fatal("health timeout")
		return nil
	}
	check := func(project, want, absent string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(30 * time.Millisecond) {
			req, err := http.NewRequestWithContext(t.Context(), "GET", client.base+"/projects/"+project+"/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z&limit=10", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.SetBasicAuth("reader", "fixture-reader")
			resp, err := client.http.Do(req)
			if err != nil {
				continue
			}
			body := string(serviceResponse(t, resp))
			if resp.StatusCode == 200 && strings.Contains(body, want) && !strings.Contains(body, absent) {
				return
			}
		}
		t.Fatalf("project %s did not contain %q exclusively", project, want)
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("stop: %v %s", err, p.logs.String())
		}
	}
	p := start()
	check("a", "a first", "b first")
	check("b", "b first", "a first")
	stop(p)
	for i, path := range paths {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := f.WriteString("2026-01-02T00:00:02Z " + string(rune('a'+i)) + " second\n")
		if err := errors.Join(writeErr, f.Close()); err != nil {
			t.Fatal(err)
		}
	}
	p = start()
	check("a", "a second", "b second")
	check("b", "b second", "a second")
	stop(p)
}
