package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestQueryRetirementOnDefaultServer(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	if err := os.Unsetenv("BOG_CAPACITY_CONTROL"); err != nil {
		t.Fatal(err)
	}

	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	start := func(t *testing.T, ctx context.Context, dir string, addr *net.TCPAddr, client serviceClient) func() {
		t.Helper()
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		client.http.Timeout = 2 * time.Second
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "")
		stopAttempted := false
		stop := func() {
			t.Helper()
			if stopAttempted || p.reaped {
				return
			}
			stopAttempted = true
			if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
				t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
			}
		}
		t.Cleanup(stop)
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return stop
	}
	row := func(second int, line string) store.Row {
		return store.Row{TS: time.Date(2026, 1, 2, 0, 0, second, 0, time.UTC), Line: line}
	}
	ingest := func(t *testing.T, ctx context.Context, client serviceClient, rows ...store.Row) {
		t.Helper()
		client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, rows)), http.StatusNoContent)
	}

	// Reserve time to stop and reap the child after the last request.
	const cleanupBudget = 6 * time.Second
	t.Run("isolated captures and restart", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second-cleanupBudget)
		defer cancel()
		dir := privateDataDir(t)
		addr, client := startupTestAddress(t)
		stop := start(t, ctx, dir, addr, client)
		a := row(3, "checkout completed id=A7 path=/orders/7")
		b := row(1, "checkout queued id=A7")
		c := row(2, "sshd failed user=ana ip=192.0.2.9")
		d := row(3, "checkout timed out id=B9 path=/orders/9")
		e := row(2, "checkout retry id=A7 path=/orders/7")
		ingest(t, ctx, client, a, b, c, a, d)

		const bounds = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:10Z"
		const filter = bounds + "&contains=checkout"
		const opening = filter + "&page=1&limit=1"
		x := requireRetirementPage(t, ctx, client, opening, true, b)
		y := requireRetirementPage(t, ctx, client, opening, true, b)
		if x == y {
			t.Fatal("independent walks returned the same cursor")
		}
		requireRetirementResponse(t, ctx, client, http.MethodPost, "/_capacity/compaction?action=retire&cursor="+url.QueryEscape(y), http.StatusNotFound, "404 page not found\n")
		ingest(t, ctx, client, e)

		for _, path := range []string{
			"/query",
			"/query?cursor=",
			bounds,
			filter,
			"/query?cursor=bad",
			filter + "&cursor=bad",
		} {
			requireRetirementResponse(t, ctx, client, http.MethodDelete, path, http.StatusBadRequest, "invalid cursor\n")
		}
		for range 2 {
			requireRetirementResponse(t, ctx, client, http.MethodDelete, "/query?cursor="+url.QueryEscape(x), http.StatusNoContent, "")
		}
		const resume = filter + "&limit=10&cursor="
		requireRetirementResponse(t, ctx, client, http.MethodGet, resume+url.QueryEscape(x), http.StatusGone, "query capture expired\n")
		requireRetirementPage(t, ctx, client, resume+url.QueryEscape(y), false, a, a, d)
		header, body := client.expectResponseContext(t, ctx, http.MethodDelete, "/events?cursor="+url.QueryEscape(y), "", http.StatusMethodNotAllowed)
		if header.Get("Allow") != http.MethodGet || len(body) != 0 {
			t.Fatalf("DELETE /events: Allow = %q, body = %q", header.Get("Allow"), body)
		}
		stop()

		start(t, ctx, dir, addr, client)
		for _, path := range []string{"/query?cursor=", filter + "&cursor="} {
			requireRetirementResponse(t, ctx, client, http.MethodDelete, path+url.QueryEscape(y), http.StatusBadRequest, "invalid cursor\n")
		}
		requireRetirementPage(t, ctx, client, filter+"&page=1&limit=10", false, b, e, a, a, d)
	})

	t.Run("retirement frees exactly one slot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second-cleanupBudget)
		defer cancel()
		addr, client := startupTestAddress(t)
		start(t, ctx, privateDataDir(t), addr, client)
		a := row(1, "worker started pid=42")
		b := row(2, "192.0.2.7 GET /orders/7 status=200")
		c := row(3, "sshd failed user=ana ip=192.0.2.9")
		ingest(t, ctx, client, a, b, c)

		const bounds = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z"
		const opening = bounds + "&page=1&limit=1"
		const resume = bounds + "&limit=2&cursor="
		var original [64]string
		issued := make(map[string]bool, len(original)+1)
		open := func() string {
			t.Helper()
			cursor := requireRetirementPage(t, ctx, client, opening, true, a)
			if issued[cursor] {
				t.Fatal("opening returned a duplicate cursor")
			}
			issued[cursor] = true
			return cursor
		}
		exhausted := func() {
			t.Helper()
			requireRetirementResponse(t, ctx, client, http.MethodGet, opening, http.StatusServiceUnavailable, "query capacity exhausted\n")
		}
		for i := range original {
			original[i] = open()
		}
		exhausted()
		for range 2 {
			requireRetirementPage(t, ctx, client, resume+url.QueryEscape(original[0]), false, b, c)
		}
		exhausted()

		retire := "/query?cursor=" + url.QueryEscape(original[0])
		requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
		replacement := open()
		exhausted()
		requireRetirementResponse(t, ctx, client, http.MethodDelete, retire, http.StatusNoContent, "")
		exhausted()
		requireRetirementResponse(t, ctx, client, http.MethodGet, resume+url.QueryEscape(original[0]), http.StatusGone, "query capture expired\n")
		for _, cursor := range []string{original[1], replacement} {
			requireRetirementPage(t, ctx, client, resume+url.QueryEscape(cursor), false, b, c)
		}
	})

	t.Run("opt-in retirement shares the issuing API", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second-cleanupBudget)
		defer cancel()
		t.Setenv("BOG_CAPACITY_CONTROL", "1")
		addr, client := startupTestAddress(t)
		start(t, ctx, privateDataDir(t), addr, client)
		a := row(1, "opening row")
		ingest(t, ctx, client, a, row(2, "terminal row"))

		const bounds = "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:04Z"
		cursor := url.QueryEscape(requireRetirementPage(t, ctx, client, bounds+"&page=1&limit=1", true, a))
		const control = "/_capacity/compaction?action=retire"
		header, body := client.expectResponseContext(t, ctx, http.MethodDelete, control+"&cursor="+cursor, "", http.StatusMethodNotAllowed)
		if header.Get("Allow") != http.MethodPost || len(body) != 0 {
			t.Fatalf("DELETE %s: Allow = %q, body = %q", control, header.Get("Allow"), body)
		}
		requireRetirementResponse(t, ctx, client, http.MethodPost, control, http.StatusBadRequest, "invalid cursor\n")
		requireRetirementResponse(t, ctx, client, http.MethodPost, control+"&cursor="+cursor, http.StatusNoContent, "")
		requireRetirementResponse(t, ctx, client, http.MethodDelete, "/query?cursor="+cursor, http.StatusNoContent, "")
		requireRetirementResponse(t, ctx, client, http.MethodGet, bounds+"&cursor="+cursor, http.StatusGone, "query capture expired\n")
	})
}

func requireRetirementPage(t *testing.T, ctx context.Context, client serviceClient, path string, more bool, want ...store.Row) string {
	t.Helper()
	header, body := client.expectResponseContext(t, ctx, http.MethodGet, path, "", http.StatusOK)
	requireRawEventRows(t, bytes.NewReader(body), want)
	cursor := header.Get("Bog-Next-Cursor")
	count := len(header.Values("Bog-Next-Cursor"))
	if (more && (cursor == "" || count != 1)) || (!more && count != 0) {
		t.Fatalf("GET %s: Bog-Next-Cursor = %q, want cursor present: %t", path, cursor, more)
	}
	return cursor
}

func requireRetirementResponse(t *testing.T, ctx context.Context, client serviceClient, method, path string, status int, want string) {
	t.Helper()
	header, body := client.expectResponseContext(t, ctx, method, path, "", status)
	if string(body) != want || len(header.Values("Bog-Next-Cursor")) != 0 {
		t.Fatalf("%s %s: body = %q, Bog-Next-Cursor = %q, want body %q and no cursor", method, path, body, header.Get("Bog-Next-Cursor"), want)
	}
}
