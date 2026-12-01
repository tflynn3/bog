//go:build linux

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestProjectSearchAdmissionThroughDisconnect(t *testing.T) {
	path := writeProjectFixture(t, `{
		"projects":["a","b","uncapped"],
		"project_options":{"a":{"search_concurrency":1},"b":{"search_concurrency":1}},
		"accounts":{
			"team":{"password":"team","grants":{"a":["send","search"],"b":["send","search"]}},
			"beta":{"password":"beta","grants":{"b":["search"]}},
			"ops":{"password":"ops","monitor":true,"grants":{}}
		}
	}`, 0600)
	binary, data := buildVolumeTestBinary(t), privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 4 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	p := startChild(t, binary, data, addr.String(), "", "-project-config", path, "-query-concurrency=2")
	startup, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	waitForCrashTestHealth(t, startup, client, p, addr.Port)

	request := func(method, path, account, data string, status int) (http.Header, []byte) {
		t.Helper()
		resp := sharedTimelineRequest(t, client, method, path, account, data)
		body := serviceResponse(t, resp)
		if resp.StatusCode != status {
			t.Fatalf("%s %s as %s = %d, want %d: %.2000s", method, path, account, resp.StatusCode, status, body)
		}
		return resp.Header, body
	}
	const lineBytes = 655360
	var first store.Row
	for i := 1; i <= 12; i++ {
		var prefix string
		switch (i - 1) % 3 {
		case 0:
			prefix = fmt.Sprintf("app job=%d ", i)
		case 1:
			prefix = fmt.Sprintf("http ip=192.0.2.%d path=/%d ", i, i)
		case 2:
			prefix = fmt.Sprintf("kernel worker=%d ", i)
		}
		line := append(make([]byte, 0, lineBytes+sha256.Size*2), prefix...)
		var key [32]byte
		for j := 0; len(line) < lineBytes; j++ {
			digest := sha256.Sum256(fmt.Appendf(key[:0], "%d:%d", i, j))
			line = hex.AppendEncode(line, digest[:])
		}
		row := store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Second), Line: string(line[:lineBytes])}
		if i == 1 {
			first = row
		}
		request(http.MethodPost, "/projects/a/ingest", "team", volumePayload(t, row), http.StatusNoContent)
	}
	beta := store.Row{
		TS:   eventEpoch.Add(20 * time.Second),
		Line: `192.0.2.9 - - [02/Jan/2026:00:00:20 +0000] "GET /beta?request_id=beta HTTP/1.1" 200 17`,
	}
	request(http.MethodPost, "/projects/b/ingest", "team", volumePayload(t, beta), http.StatusNoContent)

	const queryA = "/projects/a/query?" + volumeBounds
	const queryB = "/projects/b/query?" + volumeBounds
	const eventsA = "/projects/a/events?class_uid=4002&" + volumeBounds
	const eventsB = "/projects/b/events?class_uid=4002&" + volumeBounds
	const timeline = "/projects/timeline?key=request&value=beta&" + volumeBounds
	dialer := net.Dialer{
		Timeout: time.Second,
		Control: func(_, _ string, socket syscall.RawConn) error {
			var optionErr error
			controlErr := socket.Control(func(fd uintptr) {
				optionErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
			})
			return errors.Join(controlErr, optionErr)
		},
	}
	slow := serviceClient{base: client.base, http: &http.Client{
		Timeout: 21 * time.Second,
		Transport: &http.Transport{
			DialContext: dialer.DialContext, DisableKeepAlives: true, ResponseHeaderTimeout: 6 * time.Second,
		},
	}}
	defer slow.http.CloseIdleConnections()
	status := func() httpapi.InstallationStatus {
		t.Helper()
		headers, body := request(http.MethodGet, "/statusz", "ops", "", http.StatusOK)
		var status httpapi.InstallationStatus
		if err := json.Unmarshal(body, &status); err != nil || headers.Get("Cache-Control") != "no-store" {
			t.Fatalf("/statusz: %v, %s, %v", headers, body, err)
		}
		if len(status.ProjectLimits) != 3 ||
			status.ProjectLimits["uncapped"] != (httpapi.ProjectLimits{}) ||
			!bytes.Contains(body, []byte(`"searches":{"limit":null,"in_flight":0,"at_limit":false,"refused":0}`)) {
			t.Fatalf("uncapped project status: %s", body)
		}
		return status
	}
	func() {
		resp := sharedTimelineRequest(t, slow, http.MethodGet, queryA+"&limit=12", "team", "")
		defer func() {
			if err := resp.Body.Close(); err != nil {
				t.Error(err)
			}
		}()
		if resp.ProtoMajor != 1 || resp.StatusCode != http.StatusOK || resp.ContentLength <= 7500000 {
			t.Fatalf("held query = %s %d with Content-Length %d", resp.Proto, resp.StatusCode, resp.ContentLength)
		}
		for _, path := range []string{queryA, eventsA, timeline} {
			headers, body := request(http.MethodGet, path, "team", "", http.StatusTooManyRequests)
			if headers.Get("Content-Type") != "application/problem+json" || len(headers.Values("Bog-Next-Cursor")) != 0 ||
				string(body) != "{\"type\":\"about:blank\",\"status\":429,\"detail\":\"Project search limit reached.\"}\n" {
				t.Fatalf("%s refusal = %v %q", path, headers, body)
			}
		}
		request(http.MethodPatch, queryA, "team", "", http.StatusMethodNotAllowed)
		if _, body := request(http.MethodDelete, queryA, "team", "", http.StatusBadRequest); string(body) != "invalid cursor\n" {
			t.Fatalf("query retirement: %q", body)
		}
		request(http.MethodGet, queryA, "beta", "", http.StatusForbidden)
		request(http.MethodGet, "/statusz", "team", "", http.StatusForbidden)
		_, raw := request(http.MethodGet, queryB, "beta", "", http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(raw), []store.Row{beta})
		_, events := request(http.MethodGet, eventsB, "beta", "", http.StatusOK)
		requireEventRows(t, bytes.NewReader(events), beta)
		_, page := request(http.MethodGet, timeline, "beta", "", http.StatusOK)
		matches := sharedTimelineArticles.FindAllSubmatch(page, -1)
		if len(matches) != 1 || string(matches[0][2]) != "b" || !strings.Contains(string(matches[0][3]), "<pre>"+html.EscapeString(beta.Line)+"</pre>") {
			t.Fatalf("beta timeline = %s", page)
		}
		snapshot := status()
		a, b := snapshot.ProjectLimits["a"].Searches, snapshot.ProjectLimits["b"].Searches
		if a.Limit == nil || *a.Limit != 1 || a.InFlight != 1 || !a.AtLimit || a.Refused != 3 ||
			b.Limit == nil || *b.Limit != 1 || b.Refused != 0 {
			t.Fatalf("search limits during delivery: a=%+v b=%+v", a, b)
		}
	}()

	waitForProjectWriteCondition(t, 5*time.Second, "search slot release after disconnect", func() bool {
		return status().ProjectLimits["a"].Searches.InFlight == 0
	})
	_, raw := request(http.MethodGet, queryA+"&limit=1", "team", "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(raw), []store.Row{first})
	if got := status().ProjectLimits["a"].Searches; got.Refused != 3 {
		t.Fatalf("drained search limit = %+v", got)
	}
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
	}
}
