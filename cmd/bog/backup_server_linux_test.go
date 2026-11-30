package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/checkpoint"
)

func TestBackupRequestValidation(t *testing.T) {
	parent := t.TempDir()
	for _, tc := range []struct {
		label, body, method string
		status              int
	}{
		{"valid basename", `{"name":"day-1.備份"}`, "POST", 201},
		{"wrong method", `{"name":"day-1.備份"}`, "GET", 405},
		{"empty body", "", "POST", 400},
		{"empty object", "{}", "POST", 400},
		{"empty name", `{"name":""}`, "POST", 400},
		{"non-string name", `{"name":1}`, "POST", 400},
		{"array", `[{"name":"safe"}]`, "POST", 400},
		{"null", `{"name":null}`, "POST", 400},
		{"dot", `{"name":"."}`, "POST", 400},
		{"dot-dot", `{"name":".."}`, "POST", 400},
		{"absolute", `{"name":"/safe"}`, "POST", 400},
		{"slash", `{"name":"safe/child"}`, "POST", 400},
		{"backslash", `{"name":"safe\\child"}`, "POST", 400},
		{"traversal", `{"name":"safe/../child"}`, "POST", 400},
		{"NUL", `{"name":"safe\u0000child"}`, "POST", 400},
		{"reserved lock", `{"name":".bog-backup-v1-lock"}`, "POST", 400},
		{"reserved stage", `{"name":".BOG-Backup-v1-stage-1"}`, "POST", 400},
		{"duplicate name", `{"name":"safe","name":"safe"}`, "POST", 400},
		{"unknown field", `{"name":"safe","other":true}`, "POST", 400},
		{"trailing value", `{"name":"safe"} {}`, "POST", 400},
		{"oversized whitespace", `{"name":"safe"}` + strings.Repeat(" ", maxBackupRequestBytes), "POST", 413},
	} {
		t.Run(tc.label, func(t *testing.T) {
			wantReceipt := backup.Receipt{Rows: 3, RecoveryPoint: strings.Repeat("a", 64)}
			var destinations []string
			handler := newBackupHandler(t.Context(), parent, func(_ context.Context, dest string) (backup.Receipt, error) {
				destinations = append(destinations, dest)
				return wantReceipt, nil
			})
			out := backupTestRequest(t.Context(), handler, tc.method, "/backups", tc.body)
			if out.Code != tc.status || out.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("response = %d %v %q, want %d and no-store", out.Code, out.Header(), out.Body, tc.status)
			}
			if tc.status == http.StatusCreated {
				if len(destinations) != 1 || destinations[0] != filepath.Join(parent, "day-1.備份") {
					t.Fatalf("export destinations = %v", destinations)
				}
				if got := readBackupReceipt(t, out); got != wantReceipt {
					t.Fatalf("receipt = %+v, want %+v", got, wantReceipt)
				}
			} else if len(destinations) != 0 {
				t.Fatalf("rejected request reached export: %v", destinations)
			}
			if tc.status == http.StatusMethodNotAllowed && out.Header().Get("Allow") != "POST" {
				t.Fatalf("Allow = %q, want POST", out.Header().Get("Allow"))
			}
		})
	}
}

func TestBackupRouteRequiresFlag(t *testing.T) {
	_, _, handler := newBackupTestServer(t)
	out := backupTestRequest(t.Context(), handler, "POST", "/backups", `{"name":"b1"}`)
	if out.Code != http.StatusNotFound {
		t.Fatalf("disabled backup returned %d %q", out.Code, out.Body)
	}
}

func TestBackupCancellationReleasesCaptureAndSlot(t *testing.T) {
	for _, source := range []string{"request", "server"} {
		t.Run(source, func(t *testing.T) {
			parent := t.TempDir()
			s, serverStop, handler := newBackupTestServer(t, "-backup-dir", parent)
			// Lock the shared publisher's guard so cancellation is exercised
			// after the real generation and WAL have been captured.
			unlock := lockBackupTestPublisher(t, parent)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := startBackupTestRequest(t, ctx, handler, `{"name":"b1"}`)
			waitForBackupCapture(t, ctx, s, done)
			busy := backupTestRequest(ctx, handler, "POST", "/backups", `{"name":"second"}`)
			if busy.Code != http.StatusServiceUnavailable || busy.Body.String() != "backup already in progress\n" {
				t.Errorf("concurrent backup = %d %q", busy.Code, busy.Body)
			}
			if source == "request" {
				cancel()
			} else {
				serverStop()
			}
			out := awaitBackupResponse(t, done)
			if out.Code != http.StatusServiceUnavailable {
				t.Fatalf("canceled backup returned %d %q", out.Code, out.Body)
			}
			assertBackupCaptures(t, s, 0)
			if _, err := os.Stat(filepath.Join(parent, "b1")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("canceled destination: %v", err)
			}
			unlock()
			if source == "request" {
				out = backupTestRequest(t.Context(), handler, "POST", "/backups", `{"name":"b1"}`)
				if out.Code != http.StatusCreated || readBackupReceipt(t, out).Rows != 0 {
					t.Fatalf("retry returned %d %q", out.Code, out.Body)
				}
				assertBackupCaptures(t, s, 0)
			}
		})
	}
}

func TestBackupRespectsCaptureBudget(t *testing.T) {
	parent := t.TempDir()
	s, _, handler := newBackupTestServer(t, "-backup-dir", parent)
	ctx := t.Context()
	limit := s.budget.Usage().Limit[checkpoint.LiveCaptures]
	reservation, err := s.budget.Reserve(ctx, checkpoint.LiveCaptures, limit)
	requireCheckpointOK(t, err)
	defer reservation.Release()
	out := backupTestRequest(ctx, handler, "POST", "/backups", `{"name":"b1"}`)
	if out.Code != http.StatusServiceUnavailable {
		t.Fatalf("backup at capture capacity returned %d %q", out.Code, out.Body)
	}
	assertBackupCaptures(t, s, limit)
	entries, err := os.ReadDir(parent)
	requireCheckpointOK(t, err)
	if len(entries) != 0 {
		t.Fatalf("backup at capture capacity left entries: %v", entries)
	}
}

func newBackupTestServer(t *testing.T, flags ...string) (*retained, context.CancelFunc, http.Handler) {
	t.Helper()
	s, err := openRetained(t.TempDir())
	requireCheckpointOK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, s.close(ctx))
	})
	c, err := parseFlags(flags, io.Discard)
	requireCheckpointOK(t, err)
	probe, err := s.root.Open(".")
	requireCheckpointOK(t, err)
	ctx, stop := context.WithCancel(t.Context())
	handler, api := newReadyHandler(ctx, c, s, probe, false)
	t.Cleanup(func() {
		stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		requireCheckpointOK(t, errors.Join(api.Close(ctx), probe.Close()))
	})
	return s, stop, handler
}

func backupTestRequest(ctx context.Context, handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	out := httptest.NewRecorder()
	handler.ServeHTTP(out, r)
	return out
}

func startBackupTestRequest(t *testing.T, ctx context.Context, handler http.Handler, body string) <-chan *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan *httptest.ResponseRecorder, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		done <- backupTestRequest(ctx, handler, "POST", "/backups", body)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Error("backup request did not exit after cancellation")
		}
	})
	return done
}

func readBackupReceipt(t *testing.T, out *httptest.ResponseRecorder) backup.Receipt {
	t.Helper()
	if got := out.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("receipt Content-Type = %q", got)
	}
	var receipt backup.Receipt
	dec := json.NewDecoder(out.Body)
	dec.DisallowUnknownFields()
	requireCheckpointOK(t, dec.Decode(&receipt))
	if err := dec.Decode(new(any)); err != io.EOF {
		t.Fatalf("expected one receipt object, got %v", err)
	}
	return receipt
}

func lockBackupTestPublisher(t *testing.T, parent string) func() {
	t.Helper()
	// The public backup format reserves this persistent sibling as the
	// publisher's lock. Hold it through the capture, without production hooks.
	f, err := os.OpenFile(filepath.Join(parent, ".bog-backup-v1-lock"), os.O_CREATE|os.O_RDWR, 0600)
	requireCheckpointOK(t, err)
	released := false
	release := func() {
		t.Helper()
		if !released {
			released = true
			requireCheckpointOK(t, f.Close())
		}
	}
	t.Cleanup(release)
	requireCheckpointOK(t, syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	return release
}

func waitForBackupCapture(t *testing.T, ctx context.Context, s *retained, done <-chan *httptest.ResponseRecorder) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for s.budget.Usage().InUse[checkpoint.LiveCaptures] == 0 {
		select {
		case <-tick.C:
		case out := <-done:
			t.Fatalf("backup completed before holding a capture: %d %q", out.Code, out.Body)
		case <-ctx.Done():
			t.Fatal("timed out waiting for backup capture")
		}
	}
}

func awaitBackupResponse(t *testing.T, done <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case out := <-done:
		return out
	case <-timer.C:
		t.Fatal("timed out waiting for backup response")
		return nil
	}
}

func assertBackupCaptures(t *testing.T, s *retained, want uint64) {
	t.Helper()
	if got := s.budget.Usage().InUse[checkpoint.LiveCaptures]; got != want {
		t.Errorf("live captures = %d, want %d", got, want)
	}
}

func TestExpandedBackupRouteRefusesAfterValidation(t *testing.T) {
	a, b, parent := privateDataDir(t), privateDataDir(t), t.TempDir()
	storage, err := openExpandedStorage(t.Context(), a, b, nil)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, storage.close(context.Background())) })
	c, err := parseFlags([]string{"-backup-dir", parent}, io.Discard)
	requireCheckpointOK(t, err)
	probe, err := storage.active.root.Open(".")
	requireCheckpointOK(t, err)
	handler, api := newStorageHandler(t.Context(), c, storage, probe, false)
	t.Cleanup(func() { requireCheckpointOK(t, errors.Join(api.Close(context.Background()), probe.Close())) })
	for _, tc := range []struct {
		method, body string
		status       int
		response     string
	}{
		{http.MethodGet, "", http.StatusMethodNotAllowed, "method not allowed\n"},
		{http.MethodPost, `{"name":"../bad"}`, http.StatusBadRequest, "invalid backup name\n"},
		{http.MethodPost, `{"name":"copy"}` + strings.Repeat(" ", maxBackupRequestBytes), http.StatusRequestEntityTooLarge, "backup request too large\n"},
		{http.MethodPost, `{"name":"copy"}`, http.StatusServiceUnavailable, "live backup unavailable for multi-volume database\n"},
	} {
		out := backupTestRequest(t.Context(), handler, tc.method, "/backups", tc.body)
		if out.Code != tc.status || out.Body.String() != tc.response {
			t.Errorf("%s response = %d %q, want %d %q", tc.method, out.Code, out.Body.String(), tc.status, tc.response)
		}
		if tc.status == http.StatusMethodNotAllowed && out.Header().Get("Allow") != http.MethodPost {
			t.Errorf("Allow = %q", out.Header().Get("Allow"))
		}
	}
	entries, err := os.ReadDir(parent)
	requireCheckpointOK(t, err)
	if len(entries) != 0 {
		t.Fatalf("refusal created entries: %v", entries)
	}
	if got := storage.active.budget.Usage().Peak[checkpoint.LiveCaptures]; got != 0 {
		t.Errorf("peak live captures = %d, want 0", got)
	}
}

func TestBackupWrappedMultiVolumeRefusal(t *testing.T) {
	handler := newBackupHandler(t.Context(), t.TempDir(), func(context.Context, string) (backup.Receipt, error) {
		return backup.Receipt{}, fmt.Errorf("wrapped: %w", &multiVolumeRefusal{operation: "live backup", path: "disk"})
	})
	out := backupTestRequest(t.Context(), handler, http.MethodPost, "/backups", `{"name":"copy"}`)
	if out.Code != http.StatusServiceUnavailable || out.Body.String() != "live backup unavailable for multi-volume database\n" {
		t.Fatalf("response: %d %q", out.Code, out.Body.String())
	}
}
