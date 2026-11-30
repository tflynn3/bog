package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestBackupCommandHTTP(t *testing.T) {
	digest := strings.Repeat("ab", 32)
	valid := `{"rows":4,"recovery_point":"` + digest + `"}`
	for _, tt := range []struct {
		name, body, diagnostic string
		status                 int
		rows                   uint64
		truncated              bool
	}{
		{name: "receipt", status: 201, body: valid + "\n", rows: 4},
		{name: "zero rows", status: 201, body: strings.Replace(valid, ":4", ":0", 1)},
		{name: "large integer", status: 201, body: strings.Replace(valid, ":4", ":18446744073709551615", 1), rows: ^uint64(0)},
		{name: "wrong success status", status: 200, body: valid, diagnostic: "HTTP 200"},
		{name: "server diagnostic", status: 409, body: "backup already exists\n", diagnostic: "backup already exists"},
		{name: "large error body", status: 500, body: strings.Repeat("x", backupResponseLimit+100), diagnostic: "HTTP 500"},
		{name: "redirect", status: 307, diagnostic: "HTTP 307"},
		{name: "truncated body", status: 201, body: valid, truncated: true, diagnostic: "unexpected EOF"},
		{name: "oversized receipt", status: 201, body: valid + strings.Repeat(" ", backupResponseLimit), diagnostic: "receipt exceeds"},
		{name: "second receipt", status: 201, body: valid + "\n" + valid, diagnostic: "invalid backup receipt"},
		{name: "empty receipt", status: 201, diagnostic: "invalid backup receipt"},
		{name: "null receipt", status: 201, body: "null", diagnostic: "invalid backup receipt"},
		{name: "missing rows", status: 201, body: `{"recovery_point":"` + digest + `"}`, diagnostic: "invalid backup receipt"},
		{name: "missing digest", status: 201, body: `{"rows":4}`, diagnostic: "invalid backup receipt"},
		{name: "null rows", status: 201, body: strings.Replace(valid, ":4", ":null", 1), diagnostic: "invalid backup receipt"},
		{name: "negative rows", status: 201, body: strings.Replace(valid, ":4", ":-1", 1), diagnostic: "invalid backup receipt"},
		{name: "duplicate rows", status: 201, body: `{"rows":0,` + valid[1:], diagnostic: "invalid backup receipt"},
		{name: "extra field", status: 201, body: `{"extra":0,` + valid[1:], diagnostic: "invalid backup receipt"},
		{name: "uppercase digest", status: 201, body: strings.Replace(valid, digest, strings.ToUpper(digest), 1), diagnostic: "invalid backup receipt"},
		{name: "invalid digest character", status: 201, body: strings.Replace(valid, digest, "z"+digest[1:], 1), diagnostic: "invalid backup receipt"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.RequestURI() != "/backups" || r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected request: %s %s %v", r.Method, r.URL, r.Header)
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != `{"name":"host"}` {
					t.Errorf("backup request body = %q, %v", body, err)
				}
				if tt.status == http.StatusTemporaryRedirect {
					w.Header().Set("Location", "/redirected")
				}
				if tt.truncated {
					w.Header().Set("Content-Length", strconv.Itoa(len(tt.body)+1))
				}
				w.WriteHeader(tt.status)
				if _, err := io.WriteString(w, tt.body); err != nil {
					t.Errorf("write backup response: %v", err)
				}
			}))
			t.Cleanup(server.Close)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			code, err := runBackupCommand(ctx, "backup", []string{"-url", server.URL + "/", "-name", "host"}, &stdout, &stderr)
			if tt.diagnostic != "" {
				if code != 1 || err == nil || !strings.Contains(err.Error(), tt.diagnostic) ||
					len(err.Error()) > backupResponseLimit+100 || stdout.Len() != 0 {
					t.Fatalf("status = %d, error = %.200v, stdout = %q", code, err, &stdout)
				}
				return
			}
			if code != 0 || err != nil || stderr.Len() != 0 {
				t.Fatalf("status = %d, error = %v, stderr = %q", code, err, &stderr)
			}
			requireBackupReceipt(t, stdout.Bytes(), backup.Receipt{Rows: tt.rows, RecoveryPoint: digest})
		})
	}
}

func TestBackupCommandArguments(t *testing.T) {
	for _, args := range [][]string{
		{"backup", "-url", "http://localhost"},
		{"backup", "-name", "host"},
		{"verify-backup"},
		{"verify-backup", "-backup", "bundle", "extra"},
		{"restore-backup", "-backup", "bundle"},
		{"restore-backup", "-dest", "restore"},
		{"restore-backup", "-data-dir", "restore"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var out bytes.Buffer
			code, err := runBackupCommand(t.Context(), args[0], args[1:], &out, io.Discard)
			if code != 2 || err == nil || out.Len() != 0 {
				t.Fatalf("status = %d, error = %v, stdout = %q", code, err, &out)
			}
		})
	}
	for _, base := range []string{"/", "http://", "ftp://localhost", "http://localhost?query", "http://localhost/#fragment"} {
		if _, err := requestBackup(t.Context(), base, "host"); err == nil {
			t.Errorf("accepted invalid base URL %q", base)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := requestBackup(ctx, "http://localhost", "host"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled backup request: %v", err)
	}
}

func requireBackupReceipt(t *testing.T, output []byte, want backup.Receipt) {
	t.Helper()
	var got backup.Receipt
	if err := json.Unmarshal(output, &got); err != nil || got != want || bytes.Count(output, []byte{'\n'}) != 1 {
		t.Fatalf("receipt = %q, decode error = %v, want %+v", output, err, want)
	}
}

func TestBackupCommandsRestoreAndRestart(t *testing.T) {
	root := t.TempDir()
	binary := filepath.Join(root, "bog")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), time.Minute)
	defer cancelBuild()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build bog: %v\n%s", err, out)
	}
	run := func(wantCode int, args ...string) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		var out, diagnostic bytes.Buffer
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Stdout, cmd.Stderr = &out, &diagnostic
		err := cmd.Run()
		if wantCode == 0 {
			if err != nil || diagnostic.Len() != 0 {
				t.Fatalf("%v failed: %v, stderr = %q", args, err, &diagnostic)
			}
		} else {
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != wantCode || out.Len() != 0 || diagnostic.Len() == 0 {
				t.Fatalf("%v = %v, stdout = %q, stderr = %q, want exit %d", args, err, &out, &diagnostic, wantCode)
			}
		}
		return out.Bytes()
	}

	epoch := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	duplicate := store.Row{TS: epoch.Add(2 * time.Second), Line: "job β ok "}
	early := store.Row{TS: epoch.Add(time.Second), Line: "ssh opened"}
	order := store.Row{TS: duplicate.TS, Line: "sent /orders/7"}
	rows := []store.Row{duplicate, early, order, duplicate}
	bundle := filepath.Join(root, "bundle")
	exportBackupCommandFixture(t, bundle, rows)
	metadata, err := os.ReadFile(filepath.Join(bundle, "bog.backup"))
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(metadata)
	want := backup.Receipt{Rows: uint64(len(rows)), RecoveryPoint: hex.EncodeToString(hash[:])}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /backups", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(want); err != nil {
			t.Errorf("write backup receipt: %v", err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	requireBackupReceipt(t, run(0, "backup", "-url", server.URL, "-name", "host"), want)
	requireBackupReceipt(t, run(0, "verify-backup", "-backup", bundle), want)
	dest := filepath.Join(root, "restored")
	requireBackupReceipt(t, run(0, "restore-backup", "-backup", bundle, "-dest", dest), want)

	t.Run("corruption", func(t *testing.T) {
		for _, name := range []string{"unexpected file", "same-size tail corruption"} {
			t.Run(name, func(t *testing.T) {
				root := t.TempDir()
				bad := filepath.Join(root, "bad")
				requireBackupReceipt(t, run(0, "restore-backup", "-backup", bundle, "-dest", bad), want)
				if name == "unexpected file" {
					if err := os.WriteFile(filepath.Join(bad, "unexpected"), []byte("x"), 0600); err != nil {
						t.Fatal(err)
					}
				} else {
					path := filepath.Join(bad, "bog.wal.tail")
					tail, err := os.ReadFile(path)
					if err != nil || len(tail) == 0 {
						t.Fatalf("read nonempty tail: %v, length %d", err, len(tail))
					}
					tail[len(tail)/2] ^= 1
					if err := os.WriteFile(path, tail, 0600); err != nil {
						t.Fatal(err)
					}
				}
				absent := filepath.Join(root, "absent")
				run(1, "verify-backup", "-backup", bad)
				run(1, "restore-backup", "-backup", bad, "-dest", absent)
				if _, err := os.Lstat(absent); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed restore changed absent destination: %v", err)
				}
			})
		}
	})

	walk := func(client serviceClient, want []store.Row) {
		t.Helper()
		q := url.Values{
			"start": {epoch.Format(time.RFC3339)},
			"end":   {epoch.Add(time.Minute).Format(time.RFC3339)},
			"limit": {"2"},
			"page":  {"1"},
		}
		for start := 0; start < len(want); start += 2 {
			end := min(len(want), start+2)
			header, body := client.expectResponse(t, http.MethodGet, "/query?"+q.Encode(), "", http.StatusOK)
			requireRawEventRows(t, bytes.NewReader(body), want[start:end])
			cursor := header.Get("Bog-Next-Cursor")
			if (cursor != "") != (end < len(want)) {
				t.Fatalf("unexpected continuation state for rows %d through %d: %q", start, end, cursor)
			}
			q.Del("page")
			q.Set("cursor", cursor)
		}
	}
	start := func() (serviceClient, *child) {
		t.Helper()
		addr, client := startupTestAddress(t)
		p := startChild(t, binary, dest, addr.String(), "")
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		client.waitReady(t, p)
		return client, p
	}
	client, process := start()
	ordered := []store.Row{early, duplicate, order, duplicate}
	walk(client, ordered)
	added := store.Row{TS: epoch.Add(3 * time.Second), Line: "replacement started"}
	client.expect(t, http.MethodPost, "/ingest", string(encodeCheckpointBatch(t, []store.Row{added})), http.StatusNoContent)
	err = process.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("SIGKILL: %v: %s", err, process.logs.String())
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("SIGKILL: %v: %s", err, process.logs.String())
	}
	client, process = start()
	walk(client, append(ordered, added))
	if err := process.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("stop replacement: %v: %s", err, process.logs.String())
	}
	requireBackupReceipt(t, run(0, "verify-backup", "-backup", bundle), want)
}

func exportBackupCommandFixture(t *testing.T, bundle string, rows []store.Row) {
	t.Helper()
	source, err := openRetained(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := source.close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if err := source.Append(encodeCheckpointBatch(t, rows), rows); err != nil {
		t.Fatal(err)
	}
	view, err := source.pinLocked(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := view.close(); err != nil {
			t.Error(err)
		}
	}()
	point := &view.point
	point.SuffixSHA256, err = rangeDigest(view.tail, point.CoveredOffset, point.CommittedEnd)
	if err != nil {
		t.Fatal(err)
	}
	if err := backup.ExportRecoveryView(t.Context(), testBackupView{&view.recoveryView}, bundle, wal.MaxTailBytes); err != nil {
		t.Fatal(err)
	}
}
