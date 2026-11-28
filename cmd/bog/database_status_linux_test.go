package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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

	"bog/internal/readiness"
)

func TestReadVmRSS(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        uint64
	}{
		{"kilobytes", "VmHWM: 9000 kB\nVmRSS:\t  1234 kB\n", 1234 * 1024},
		{"missing", "VmHWM: 9000 kB\n", 0},
		{"wrong unit", "VmRSS: 42 bytes\n", 0},
		{"negative", "VmRSS: -1 kB\n", 0},
		{"zero", "VmRSS: 0 kB\n", 0},
		{"overflow", "VmRSS: 18014398509481984 kB\n", 0},
		{"trailing fields", "VmRSS: 42 kB extra\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readVmRSS(strings.NewReader(tc.input))
			if got != tc.want || (err != nil) != (tc.want == 0) {
				t.Fatalf("VmRSS = %d, %v, want %d", got, err, tc.want)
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
	h := withDatabaseStatus(t.Context(), http.NotFoundHandler(), func() (readiness.Snapshot, error) {
		return readiness.Snapshot{}, syscall.EIO
	}, func(context.Context) (uint64, error) {
		return 0, syscall.EIO
	}, func() (uint64, error) {
		return 0, syscall.EIO
	})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/statusz", nil))
	var got databaseStatus
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := databaseStatus{Health: "online", WriteStatus: "not_ready", ResidentMemoryBudgetBytes: 268435456}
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
				h := withDatabaseStatus(serverCtx, http.NotFoundHandler(), func() (readiness.Snapshot, error) {
					return readiness.Snapshot{Ready: true, AvailableBytes: new(uint64(8192))}, nil
				}, func(ctx context.Context) (uint64, error) {
					if scans.Add(1) == 1 {
						<-ctx.Done()
						return 0, ctx.Err()
					}
					return 512, nil
				}, func() (uint64, error) { return 1024, nil })
				first := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					defer close(done)
					h.ServeHTTP(first, httptest.NewRequestWithContext(requestCtx, http.MethodGet, "/statusz", nil))
				}()
				synctest.Wait()

				competing := func() databaseStatus {
					t.Helper()
					w := httptest.NewRecorder()
					h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/statusz", nil))
					var got databaseStatus
					if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 {
						t.Fatalf("competing GET /statusz = %d %s (%v)", w.Code, w.Body, err)
					}
					return got
				}
				if got := competing(); scans.Load() != 1 || got.DataDirectoryAllocatedBytes != nil || got.WriteStatus != "ready" {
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

func TestCheckpointCompressionStatusAfterRestart(t *testing.T) {
	dir := t.TempDir()
	read := func(s *retained) checkpointCompressionStatus {
		t.Helper()
		c, err := parseFlags(nil, io.Discard)
		requireCheckpointOK(t, err)
		probe, err := s.root.Open(".")
		requireCheckpointOK(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		h, api := newReadyHandler(ctx, c, s, probe, false)
		defer func() {
			cancel()
			requireCheckpointOK(t, errors.Join(api.Close(t.Context()), probe.Close()))
		}()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/checkpointz", nil))
		var status checkpointCompressionStatus
		if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil || w.Code != 200 {
			t.Fatalf("checkpoint status = %d %s (%v)", w.Code, w.Body, err)
		}
		if status.UncompressedBytes == nil || status.StoredBytes == nil {
			t.Fatalf("checkpoint totals missing: %s", w.Body)
		}
		return status
	}
	populate := func() checkpointCompressionStatus {
		t.Helper()
		s, err := openRetained(dir)
		requireCheckpointOK(t, err)
		defer func() { requireCheckpointOK(t, s.close(t.Context())) }()
		if got := read(s); *got.StoredBytes != 0 || *got.UncompressedBytes != 0 {
			t.Fatalf("empty database has nonzero checkpoint totals: %+v", got)
		}
		rows := checkpointTestRows(400)
		requireCheckpointOK(t, s.Append(encodeCheckpointBatch(t, rows), rows))
		requireCheckpointOK(t, s.compact(t.Context(), compactionJob{cutoff: uint64(len(rows))}))
		requireCheckpointOK(t, s.reclaim(t.Context()))
		got := read(s)
		if got.Rows != uint64(len(rows)) || got.DictionaryRows != got.Rows || !got.OrdinaryWALRetired ||
			*got.StoredBytes == 0 || *got.UncompressedBytes <= *got.StoredBytes {
			t.Fatalf("checkpoint status = %+v, totals = %d / %d", got, *got.UncompressedBytes, *got.StoredBytes)
		}
		return got
	}
	want := populate()
	s, err := openRetained(dir)
	requireCheckpointOK(t, err)
	defer func() { requireCheckpointOK(t, s.close(t.Context())) }()
	got := read(s)
	if got.checkpointStatus != want.checkpointStatus ||
		*got.UncompressedBytes != *want.UncompressedBytes || *got.StoredBytes != *want.StoredBytes {
		t.Errorf("checkpoint totals changed after reopening: %d / %d, want %d / %d",
			*got.UncompressedBytes, *got.StoredBytes, *want.UncompressedBytes, *want.StoredBytes)
	}
}
