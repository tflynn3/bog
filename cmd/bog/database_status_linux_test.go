package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/httpapi"
	"bog/internal/readiness"
)

func TestReadVmRSS(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        uint64
		wantErr     bool
	}{
		{"kilobytes", "VmHWM: 9000 kB\nVmRSS:\t  1234 kB\n", 1234 * 1024, false},
		{"missing", "VmHWM: 9000 kB\n", 0, true},
		{"wrong unit", "VmRSS: 42 bytes\n", 0, true},
		{"negative", "VmRSS: -1 kB\n", 0, true},
		{"zero", "VmRSS: 0 kB\n", 0, false},
		{"overflow", "VmRSS: 18014398509481984 kB\n", 0, true},
		{"trailing fields", "VmRSS: 42 kB extra\n", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readVmRSS(strings.NewReader(tc.input))
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("VmRSS = %d, %v, want %d with error=%t", got, err, tc.want, tc.wantErr)
			}
		})
	}
	if _, err := readVmRSS(errReader{}); !errors.Is(err, syscall.EIO) {
		t.Errorf("VmRSS read failure: %v", err)
	}
	if got, err := processRSS(); err != nil || got == 0 {
		t.Errorf("actual process VmRSS = %d, %v", got, err)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, syscall.EIO }

func TestDataDirectoryAllocationUsesPinnedTree(t *testing.T) {
	base := t.TempDir()
	original := filepath.Join(base, "data")
	if err := os.MkdirAll(filepath.Join(original, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	write := func(path string) {
		t.Helper()
		if err := os.WriteFile(path, make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(original, "nested", "allocated"))
	write(filepath.Join(base, "outside"))
	if err := os.Link(filepath.Join(original, "nested", "allocated"), filepath.Join(original, "hardlink")); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{
		"outside": "../outside", "dangling": "absent", "loop": ".", "dir": "nested",
	} {
		if err := os.Symlink(target, filepath.Join(original, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.Mkfifo(filepath.Join(original, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	sparse, err := os.Create(filepath.Join(original, "sparse"))
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(sparse.Truncate(1<<30), sparse.Close()); err != nil {
		t.Fatal(err)
	}
	dir, err := os.Open(original)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			if err := dir.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	pinned := filepath.Join(base, "pinned")
	if err := os.Rename(original, pinned); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(original, 0700); err != nil {
		t.Fatal(err)
	}
	want := duAllocatedBytes(t, pinned)
	for range 2 {
		if got, err := dataDirectoryAllocation(t.Context(), dir); err != nil || got != want {
			t.Errorf("directory allocation = %d, %v, want %d", got, err, want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := dataDirectoryAllocation(ctx, dir); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled scan: %v", err)
	}
	closed = true
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := dataDirectoryAllocation(t.Context(), dir); err == nil || got != 0 {
		t.Errorf("closed directory scan = %d, %v", got, err)
	}
}

func duAllocatedBytes(t *testing.T, path string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "du", "-s", "-B1", "--", path).CombinedOutput()
	if err != nil {
		t.Fatalf("du: %v: %s", err, out)
	}
	size, _, ok := strings.Cut(string(out), "\t")
	n, err := strconv.ParseUint(size, 10, 64)
	if !ok || err != nil {
		t.Fatalf("decode du output %q: %v", out, err)
	}
	return n
}

func TestDatabaseStatusMeasurementErrors(t *testing.T) {
	provider := newBrowserStatusProvider(t.Context(), func() (readiness.Snapshot, error) {
		return readiness.Snapshot{}, syscall.EIO
	}, func(context.Context) (uint64, error) {
		return 0, syscall.EIO
	}, func() (uint64, error) {
		return 0, syscall.EIO
	}, func() checkpointStatus { return checkpointStatus{} })
	h := httpapi.NewBrowserHandler(provider)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/statusz", nil))
	var got httpapi.DatabaseStatus
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := httpapi.DatabaseStatus{
		Health: "online", WriteStatus: httpapi.WriteNotReady, EventSearchStatus: httpapi.EventSearchReady,
		ResidentMemoryBudgetBytes: 268435456,
	}
	if got != want || w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("GET /statusz = %d %s %v", w.Code, w.Body, w.Header())
	}
}

func TestDatabaseStatusBoundsAndCancelsScans(t *testing.T) {
	for _, stopWith := range []string{"client", "server"} {
		t.Run(stopWith, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				serverCtx, stopServer := context.WithCancel(t.Context())
				defer stopServer()
				requestCtx, stopRequest := context.WithCancel(t.Context())
				defer stopRequest()

				var scans atomic.Int32
				provider := newBrowserStatusProvider(serverCtx, func() (readiness.Snapshot, error) {
					return readiness.Snapshot{Ready: true, AvailableBytes: new(uint64(8192))}, nil
				}, func(ctx context.Context) (uint64, error) {
					if scans.Add(1) == 1 {
						<-ctx.Done()
						return 0, ctx.Err()
					}
					return 512, nil
				}, func() (uint64, error) { return 1024, nil }, func() checkpointStatus { return checkpointStatus{} })
				h := httpapi.NewBrowserHandler(provider)
				first := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					defer close(done)
					h.ServeHTTP(first, httptest.NewRequestWithContext(requestCtx, http.MethodGet, "/", nil))
				}()
				synctest.Wait()

				competing := func() httpapi.DatabaseStatus {
					t.Helper()
					w := httptest.NewRecorder()
					h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/statusz", nil))
					var got httpapi.DatabaseStatus
					if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 {
						t.Fatalf("competing GET /statusz = %d %s (%v)", w.Code, w.Body, err)
					}
					return got
				}
				if got := competing(); scans.Load() != 1 || got.DataDirectoryAllocatedBytes != nil || got.WriteStatus != httpapi.WriteReady {
					t.Fatalf("overlapping status = %+v, scans = %d", got, scans.Load())
				}
				if stopWith == "client" {
					stopRequest()
				} else {
					stopServer()
				}
				synctest.Wait()
				select {
				case <-done:
					if first.Code != http.StatusServiceUnavailable {
						t.Errorf("canceled status = %d %s", first.Code, first.Body)
					}
				default:
					t.Fatal("status handler did not stop the scan")
				}
				if stopWith == "client" {
					if got := competing(); scans.Load() != 2 || got.DataDirectoryAllocatedBytes == nil || *got.DataDirectoryAllocatedBytes != 512 {
						t.Errorf("scan admission did not recover: %+v, scans = %d", got, scans.Load())
					}
				}
			})
		})
	}
}

func TestDirectoryAllocationRetry(t *testing.T) {
	missing := fmt.Errorf("entry disappeared: %w", syscall.ENOENT)
	for _, tc := range []struct {
		name     string
		first    error
		second   error
		cancel   bool
		attempts int
		wantErr  error
	}{
		{"success", nil, nil, false, 1, nil},
		{"vanished entry", errors.Join(missing), nil, false, 2, nil},
		{"persistent disappearance", missing, missing, false, 2, syscall.ENOENT},
		{"other failure", syscall.EIO, nil, false, 1, syscall.EIO},
		{"cleanup failure", fmt.Errorf("scan: %w", errors.Join(missing, syscall.EIO)), nil, false, 1, syscall.EIO},
		{"retry fails", missing, syscall.EACCES, false, 2, syscall.EACCES},
		{"canceled between attempts", missing, nil, true, 1, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			attempts := 0
			n, err := retryDirectoryAllocation(ctx, func(context.Context) (uint64, error) {
				attempts++
				if attempts == 1 {
					if tc.cancel {
						cancel()
					}
					if tc.first != nil {
						return 0, tc.first
					}
					return 4096, nil
				}
				if tc.second != nil {
					return 0, tc.second
				}
				return 8192, nil
			})
			if !errors.Is(err, tc.wantErr) || attempts != tc.attempts {
				t.Fatalf("allocation = %d, %v after %d attempts, want error %v after %d attempts", n, err, attempts, tc.wantErr, tc.attempts)
			}
			if err == nil && n != uint64(tc.attempts)*4096 {
				t.Fatalf("allocation = %d, want only the last attempt's bytes", n)
			}
		})
	}
}
