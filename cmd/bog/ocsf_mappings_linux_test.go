package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const shippedMappings = `{"mappings":[
	{"pattern":"^local-auth user=(?P<name>\\S+) status=(?P<status>\\S+) ip=(?P<ip>\\S+)$","class_uid":3002,
	 "fields":{"user.name":"${name}","status_id":"${status}","src_endpoint.ip":"${ip}"}},
	{"pattern":"^local-auth user=\\S+ status=\\S+ ip=\\S+$","class_uid":3002,
	 "fields":{"user.name":"fallback","status_id":2}},
	{"pattern":"^Jan .* sshd","class_uid":3002,"fields":{"user.name":"shadowed","status_id":2}},
	{"pattern":"^edge (?P<ip>\\S+) (?P<path>\\S+) (?P<code>\\S+)$","class_uid":4002,
	 "fields":{"http_request.http_method":"GET","http_request.url.path":"${path}","http_response.code":"${code}","src_endpoint.ip":"${ip}"}}
]}`

func TestShippedOCSFMappings(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}

	rules := filepath.Join(t.TempDir(), "rules.json")
	writeRules := func(input string) {
		t.Helper()
		if err := os.WriteFile(rules, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
	}
	dir := privateDataDir(t)
	addr, client := startupTestAddress(t)
	flags := []string{"-ocsf-mappings", rules}

	for _, tc := range []struct {
		name, input, want string
	}{
		{"missing file", "", "no such file"},
		{"unknown capture", strings.Replace(shippedMappings, "${name}", "${missing}", 1), `field "user.name": unknown capture "missing"`},
		{"malformed pattern", strings.Replace(shippedMappings, "^local-auth", "[local-auth", 1), "invalid pattern"},
		{"malformed document", `{"mappings":null}`, "expected a mappings array"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.input != "" {
				writeRules(tc.input)
			}
			stderr := runFailingStartup(t, binary, dir, client, 2, flags...)
			if !strings.Contains(stderr, rules) || !strings.Contains(stderr, tc.want) {
				t.Fatalf("startup stderr = %q, want %s and %q", stderr, rules, tc.want)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("invalid startup touched storage: entries %v, err %v", entries, err)
			}
		})
	}
	writeRules(shippedMappings)
	t.Setenv("BOG_CAPACITY_CONTROL", "1")
	start := func(extra ...string) *child {
		t.Helper()
		p := startChild(t, binary, dir, addr.String(), "", append(flags, extra...)...)
		client.waitReady(t, p)
		client.expect(t, http.MethodGet, "/healthz", "", http.StatusOK)
		return p
	}
	row := func(seconds int, line string) store.Row {
		return store.Row{TS: eventEpoch.Add(time.Duration(seconds) * time.Second), Line: line}
	}
	builtin := row(1, "Jan  2 00:00:01 host sshd[42]: Accepted password for Bea from 192.0.2.7 port 4242 ssh2")
	auth := row(2, "local-auth user=Ana status=1 ip=2001:0DB8:0::7")
	fallback := row(2, "local-auth user=Ana status=bad ip=2001:0DB8:0::7")
	const path = "/app/%2f%20%25"
	httpEvent := row(3, "edge 2001:DB8::7 "+path+" 204")
	badCode := row(4, "edge 2001:DB8::7 "+path+" 700")
	rawOnly := row(5, "unmapped literal log line")
	suffix := []store.Row{fallback, auth, badCode, rawOnly, httpEvent}
	post := func(rows ...store.Row) {
		t.Helper()
		var payload bytes.Buffer
		enc := json.NewEncoder(&payload)
		for _, row := range rows {
			if err := enc.Encode(row); err != nil {
				t.Fatal(err)
			}
		}
		client.expect(t, http.MethodPost, "/ingest", payload.String(), http.StatusNoContent)
	}

	const bounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"
	const authQuery = "/events?" + bounds + "&class_uid=3002"
	const httpQuery = "/events?" + bounds + "&class_uid=4002"
	builtinEvent := wantLocalEvent{builtin, `{"class_uid":3002,"src_endpoint":{"ip":"192.0.2.7"},"user":{"name":"Bea"},"status_id":1}`}
	mappedAuth := wantLocalEvent{auth, `{"class_uid":3002,"src_endpoint":{"ip":"2001:db8::7"},"user":{"name":"Ana"},"status_id":1}`}
	mappedFallback := wantLocalEvent{fallback, `{"class_uid":3002,"user":{"name":"fallback"},"status_id":2}`}
	mappedHTTP := wantLocalEvent{httpEvent, `{"class_uid":4002,"src_endpoint":{"ip":"2001:db8::7"},"http_request":{"http_method":"GET","url":{"path":"/app/%2f%20%25"}},"http_response":{"code":204}}`}

	check := func(t *testing.T) {
		t.Helper()
		for _, tc := range []struct {
			query string
			want  []wantLocalEvent
		}{
			{authQuery, []wantLocalEvent{builtinEvent, mappedFallback, mappedAuth}},
			{authQuery + "&user.name=Ana&status_id=1&src_endpoint.ip=2001:0db8:0::7", []wantLocalEvent{mappedAuth}},
			{authQuery + "&user.name=shadowed", nil},
			{authQuery + "&status_id=2&user.name=fallback", []wantLocalEvent{mappedFallback}},
			{httpQuery, []wantLocalEvent{mappedHTTP}},
			{httpQuery + "&http_request.url.path=" + url.QueryEscape(path) + "&http_response.code=204&src_endpoint.ip=2001:0DB8::7", []wantLocalEvent{mappedHTTP}},
			{httpQuery + "&http_request.url.path=" + url.QueryEscape("/app// %"), nil},
		} {
			requireLocalEvents(t, client.expect(t, http.MethodGet, tc.query, "", http.StatusOK), tc.want)
		}
		data := client.expect(t, http.MethodGet, "/query?"+bounds, "", http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(data), []store.Row{builtin, fallback, auth, httpEvent, badCode, rawOnly})
	}

	p := start()
	post(builtin)
	post(suffix...)
	t.Run("append", check)
	for _, method := range []string{http.MethodHead, http.MethodPost, http.MethodDelete} {
		header, _ := client.expectResponse(t, method, authQuery, "", http.StatusMethodNotAllowed)
		if header.Get("Allow") != http.MethodGet {
			t.Fatalf("%s /events Allow = %q", method, header.Get("Allow"))
		}
	}
	p.stop(t)

	p = start()
	t.Run("WAL replay", check)
	client.expect(t, http.MethodPost, "/_capacity/compaction?action=start&cutoff=1", "", http.StatusOK)
	compactionCtx, cancelCompaction := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelCompaction()
	for {
		var status compactionStatus
		_, body := client.expectResponseContext(t, compactionCtx, http.MethodGet, "/_capacity/compaction?action=status&cutoff=1", "", http.StatusOK)
		if err := json.Unmarshal(body, &status); err != nil {
			t.Fatal(err)
		}
		if status.State == "complete" && status.CoveredRows == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Run("replacement tail", check)
	p.stop(t)

	p = start("-query-work-budget=1200")
	body := client.expect(t, http.MethodGet, httpQuery, "", http.StatusServiceUnavailable)
	if string(body) != "query work budget exhausted\n" {
		t.Fatalf("budget refusal = %q", body)
	}
	p.stop(t)
}

type wantLocalEvent struct {
	row  store.Row
	json string
}

func requireLocalEvents(t *testing.T, data []byte, want []wantLocalEvent) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	for _, expected := range want {
		var got struct {
			store.Row
			Event map[string]any
		}
		if err := dec.Decode(&got); err != nil {
			t.Fatalf("read projected row %q: %v", expected.row.Line, err)
		}
		var event map[string]any
		if err := json.Unmarshal([]byte(expected.json), &event); err != nil {
			t.Fatal(err)
		}
		if got.Row != expected.row || !reflect.DeepEqual(got.Event, event) {
			t.Fatalf("event = %+v, want %+v and %s", got, expected.row, expected.json)
		}
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		t.Fatalf("wanted %d events, got trailing data in %s (%v)", len(want), data, err)
	}
}

func TestOCSFMappingsFileValidation(t *testing.T) {
	dir := t.TempDir()
	pipe := filepath.Join(dir, "rules.fifo")
	if err := syscall.Mkfifo(pipe, 0600); err != nil {
		t.Fatal(err)
	}
	oversized := filepath.Join(dir, "oversized.json")
	if err := os.WriteFile(oversized, bytes.Repeat([]byte{' '}, ingest.MaxMappingBytes+1), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ path, want string }{
		{dir, "regular mappings file"},
		{pipe, "regular mappings file"},
		{oversized, "exceeds"},
	} {
		if _, err := parseFlags([]string{"-ocsf-mappings", tc.path}, io.Discard); err == nil ||
			!strings.Contains(err.Error(), tc.path) || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("parseFlags(%q) = %v, want %q", tc.path, err, tc.want)
		}
	}
}
