//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestProjectWriteGateConcurrentAdmission(t *testing.T) {
	const writers = 16
	for _, limit := range []int{0, 1, 2, 3} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			gate := &projectWriteGate{limit: limit}
			var attempted, finished sync.WaitGroup
			attempted.Add(writers)
			finished.Add(writers)
			release := make(chan struct{})
			for range writers {
				go func() {
					defer finished.Done()
					acquired := gate.TryAcquire()
					attempted.Done()
					if acquired {
						<-release
						gate.Release()
					}
				}()
			}
			attempted.Wait()
			held := gate.snapshot()
			close(release)
			finished.Wait()
			drained := gate.snapshot()

			want := writers
			if limit != 0 {
				want = limit
			}
			if held.InFlight != want || held.Refused != uint64(writers-want) ||
				held.AtLimit != (limit != 0) || (held.Limit == nil) != (limit == 0) ||
				(held.Limit != nil && *held.Limit != limit) {
				t.Fatalf("held snapshot = %+v, configured limit=%d", held, limit)
			}
			if drained.InFlight != 0 || drained.AtLimit || drained.Refused != held.Refused {
				t.Fatalf("drained snapshot = %+v, held = %+v", drained, held)
			}
		})
	}
}

func TestProjectWriteAdmissionAndFollowerReplay(t *testing.T) {
	source := filepath.Join(t.TempDir(), "worker.log")
	if err := os.WriteFile(source, nil, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := writeProjectFixture(t, fmt.Sprintf(`{
		"projects":["a","b","uncapped"],
		"project_options":{"a":{"write_concurrency":1,"follow_files":[%q]},"b":{"write_concurrency":1}},
		"accounts":{
			"team":{"password":"team","grants":{"a":["send","search"],"b":["send","search"]}},
			"sender":{"password":"sender","grants":{"a":["send"]}},
			"ops":{"password":"ops","monitor":true,"grants":{}}
		}
	}`, source), 0600)
	binary, data := buildVolumeTestBinary(t), privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 3 * time.Second
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, data, addr.String(), "", "-project-config", cfg)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
		}
	}
	request := func(account, method, path, body string, code int) (http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if account != "" {
			req.SetBasicAuth(account, account)
		}
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		result := serviceResponse(t, resp)
		if resp.StatusCode != code {
			t.Fatalf("%s %s: status=%d body=%q, want %d", method, path, resp.StatusCode, result, code)
		}
		return resp.Header, result
	}
	status := func() httpapi.ProjectWriteStatus {
		t.Helper()
		headers, body := request("ops", http.MethodGet, "/statusz", "", http.StatusOK)
		var snapshot httpapi.InstallationStatus
		if err := json.Unmarshal(body, &snapshot); err != nil {
			t.Fatal(err)
		}
		a, hasA := snapshot.ProjectLimits["a"]
		b, hasB := snapshot.ProjectLimits["b"]
		uncapped, hasUncapped := snapshot.ProjectLimits["uncapped"]
		if headers.Get("Cache-Control") != "no-store" || snapshot.WriteStatus != httpapi.WriteReady ||
			!hasA || a.Writes.Limit == nil || *a.Writes.Limit != 1 ||
			!hasB || b.Writes.Limit == nil || *b.Writes.Limit != 1 ||
			b.Writes.InFlight != 0 || b.Writes.AtLimit || b.Writes.Refused != 0 ||
			!hasUncapped || uncapped.Writes != (httpapi.ProjectWriteStatus{}) ||
			!bytes.Contains(body, []byte(`"uncapped":{"writes":{"limit":null,`)) {
			t.Fatalf("installation status: %s", body)
		}
		return a.Writes
	}
	query := func(project string) []byte {
		t.Helper()
		_, body := request("team", http.MethodGet, "/projects/"+project+"/query?"+volumeBounds, "", http.StatusOK)
		return body
	}
	const ingestA, ingestB = "/projects/a/ingest", "/projects/b/ingest"
	first := store.Row{TS: eventEpoch.Add(time.Second), Line: "a-first"}
	retry := store.Row{TS: first.TS, Line: "a-retry"}
	beta := store.Row{TS: first.TS, Line: "b-first"}
	firstBatch, retryBatch := volumePayload(t, first), volumePayload(t, retry)
	p := start()
	conn, reader := openProjectIngestSocket(t, addr.String(), ingestA, "team", "team", len(firstBatch), true)
	requireProjectContinue(t, reader)

	// Withhold this competing request's body too, so an accidental drain
	// would block the refusal even on a connection without Expect.
	denied, deniedReader := openProjectIngestSocket(t, addr.String(), ingestA, "sender", "sender", len(retryBatch), false)
	resp, err := http.ReadResponse(deniedReader, nil)
	if err != nil {
		t.Fatalf("read refusal without sending body: %v", err)
	}
	body := serviceResponse(t, resp)
	var problem struct {
		Type   string `json:"type"`
		Status int    `json:"status"`
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(body, &problem); err != nil || resp.StatusCode != http.StatusTooManyRequests ||
		resp.Header.Get("Content-Type") != "application/problem+json" || !resp.Close ||
		problem.Type != "about:blank" || problem.Status != http.StatusTooManyRequests || problem.Detail != "Project write limit reached." {
		t.Fatalf("refusal = %s %v %q, decode err=%v", resp.Status, resp.Header, body, err)
	}
	closeProjectIngestSocket(t, denied)
	request("team", http.MethodPatch, ingestA, "", http.StatusMethodNotAllowed)
	request("ops", http.MethodPost, ingestA, retryBatch, http.StatusForbidden)
	request("team", http.MethodGet, "/statusz", "", http.StatusForbidden)
	request("", http.MethodGet, "/statusz", "", http.StatusUnauthorized)
	request("team", http.MethodPost, ingestB, volumePayload(t, beta), http.StatusNoContent)
	if got := status(); !got.AtLimit || got.InFlight != 1 || got.Refused != 1 {
		t.Fatalf("status while held = %+v", got)
	}
	requireRawEventRows(t, bytes.NewReader(query("a")), nil)
	if _, err := io.WriteString(conn, firstBatch); err != nil {
		t.Fatal(err)
	}
	resp, err = http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	if body := serviceResponse(t, resp); resp.StatusCode != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("held ingest = %s %q", resp.Status, body)
	}
	closeProjectIngestSocket(t, conn)
	requireRawEventRows(t, bytes.NewReader(query("a")), []store.Row{first})
	request("sender", http.MethodPost, ingestA, retryBatch, http.StatusNoContent)

	conn, reader = openProjectIngestSocket(t, addr.String(), ingestA, "team", "team", len(firstBatch), true)
	requireProjectContinue(t, reader)
	fileRows := []store.Row{
		{TS: eventEpoch.Add(2 * time.Second), Line: "2026-01-02T00:00:02Z worker job=alpha started"},
		{TS: eventEpoch.Add(3 * time.Second), Line: "2026-01-02T00:00:03Z worker job=beta finished"},
	}
	file, err := os.OpenFile(source, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(file, fileRows[0].Line+"\n"+fileRows[1].Line+"\n")
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	waitForProjectWriteCondition(t, 4*time.Second, "file follower refusal", func() bool {
		got := status()
		return got.AtLimit && got.InFlight == 1 && got.Refused >= 2
	})
	requireRawEventRows(t, bytes.NewReader(query("a")), []store.Row{first, retry})
	closeProjectIngestSocket(t, conn)
	wantA := append([]store.Row{first, retry}, fileRows...)
	wantBody := volumePayload(t, wantA...)
	waitForProjectWriteCondition(t, 8*time.Second, "durable file rows after disconnect", func() bool {
		return string(query("a")) == wantBody && status().InFlight == 0
	})
	stop(p)

	p = start()
	requireRawEventRows(t, bytes.NewReader(query("a")), wantA)
	requireRawEventRows(t, bytes.NewReader(query("b")), []store.Row{beta})
	if got := status(); got.AtLimit || got.InFlight != 0 || got.Refused != 0 {
		t.Fatalf("status after restart = %+v", got)
	}
	time.Sleep(2 * followPoll)
	requireRawEventRows(t, bytes.NewReader(query("a")), wantA)
	stop(p)
}

func openProjectIngestSocket(t *testing.T, addr, path, account, password string, size int, expectContinue bool) (net.Conn, *bufio.Reader) {
	t.Helper()
	dialer := net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeProjectIngestSocket(t, conn) })
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var expect string
	if expectContinue {
		expect = "Expect: 100-continue\r\n"
	}
	auth := base64.StdEncoding.EncodeToString([]byte(account + ":" + password))
	if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Basic %s\r\nContent-Length: %d\r\n%s\r\n", path, addr, auth, size, expect); err != nil {
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

func requireProjectContinue(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	if body := serviceResponse(t, resp); resp.StatusCode != http.StatusContinue {
		t.Fatalf("expected 100 Continue, got %s %q", resp.Status, body)
	}
}

func closeProjectIngestSocket(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("close ingest connection: %v", err)
	}
}

func waitForProjectWriteCondition(t *testing.T, timeout time.Duration, description string, check func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for !check() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", description)
		}
	}
}
