package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/store"
	"bog/internal/wal"
)

const (
	upgradePrefix = "{\"ts\":\"2026-01-02T00:00:02Z\",\"line\":\"same time, first\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"réessai\"}\n"
	upgradeSuffix = "{\"ts\":\"2026-01-02T00:00:02Z\",\"line\":\"same time, second\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:00Z\",\"line\":\"backfill\\n<raw>\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"réessai\"}\n"
	upgradeOrdered = "{\"ts\":\"2026-01-02T00:00:00Z\",\"line\":\"backfill\\n<raw>\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"réessai\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:01Z\",\"line\":\"réessai\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:02Z\",\"line\":\"same time, first\"}\n" +
		"{\"ts\":\"2026-01-02T00:00:02Z\",\"line\":\"same time, second\"}\n"
)

func TestExportStoppedOrdinary(t *testing.T) {
	for _, withCheckpoint := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint=%t", withCheckpoint), func(t *testing.T) {
			dir := t.TempDir()
			appendOrdinary := func(payload string) {
				t.Helper()
				l, err := wal.Open(dir, &store.Store{})
				if err != nil {
					t.Fatal(err)
				}
				if err := errors.Join(appendUpgradeBatch(l.Append, payload), l.Close()); err != nil {
					t.Fatal(err)
				}
			}
			appendOrdinary(upgradePrefix)
			if withCheckpoint {
				l, err := checkpoint.OpenLegacy(dir)
				if err != nil {
					t.Fatal(err)
				}
				m, err := l.Publish()
				if err := errors.Join(err, l.Close()); err != nil {
					t.Fatal(err)
				}
				if m.NextOrdinal != 2 {
					t.Fatalf("checkpoint next ordinal = %d", m.NextOrdinal)
				}
			}
			appendOrdinary(upgradeSuffix)
			appendTornUpgradeTail(t, filepath.Join(dir, "bog.wal"))

			l, err := wal.Open(dir, &store.Store{})
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			lockErr := exportStopped(t.Context(), dir, &out)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if lockErr == nil || !strings.Contains(lockErr.Error(), "locked") || out.Len() != 0 {
				t.Fatalf("export while writer holds lock: %v, stdout %q", lockErr, &out)
			}
			// Writable recovery truncated the previous torn bytes. Export
			// must leave new torn bytes and the file namespace intact.
			appendTornUpgradeTail(t, filepath.Join(dir, "bog.wal"))
			if err := os.Chmod(dir, 0500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Chmod(dir, 0700); err != nil {
					t.Error(err)
				}
			})
			t.Setenv("TMPDIR", dir)
			before := upgradeFiles(t, dir)
			if err := exportStopped(t.Context(), dir, &out); err != nil {
				t.Fatal(err)
			}
			if out.String() != upgradeOrdered {
				t.Fatalf("export: %q", &out)
			}
			if after := upgradeFiles(t, dir); !reflect.DeepEqual(before, after) {
				t.Fatal("export changed the ordinary data directory")
			}
			wantErr := errors.New("output unavailable")
			if err := exportStopped(t.Context(), dir, upgradeErrorWriter{wantErr}); !errors.Is(err, wantErr) {
				t.Fatalf("stdout failure: %v", err)
			}
		})
	}
}

func TestVerifiedUpgradeCopy(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, err := openRetained(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if s != nil {
			if err := s.close(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
	if err := appendUpgradeBatch(s.Append, upgradePrefix); err != nil {
		t.Fatal(err)
	}
	if err := s.compact(ctx, compactionJob{cutoff: 2}); err != nil {
		t.Fatal(err)
	}
	if err := appendUpgradeBatch(s.Append, upgradeSuffix); err != nil {
		t.Fatal(err)
	}
	a, err := s.wal.ReadAuthority()
	if err != nil {
		t.Fatal(err)
	}
	if a.NextOrdinal != 2 || a.CommittedOrdinal != 5 || a.TailBase != a.CoveredOffset {
		t.Fatalf("fixture did not select a mixed tail-only view: %+v", a)
	}
	if err := s.close(ctx); err != nil {
		t.Fatal(err)
	}
	s = nil
	beforeSource := upgradeFiles(t, dir)

	refDir, copyDir := t.TempDir(), t.TempDir()
	for _, dst := range []string{refDir, copyDir} {
		if err := os.CopyFS(dst, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		appendTornUpgradeTail(t, filepath.Join(dst, a.Tail))
	}
	if normal, err := openRetained(copyDir); err == nil {
		t.Fatal(errors.Join(errors.New("ordinary startup accepted copied inode"), normal.close(ctx)))
	} else if !strings.Contains(err.Error(), "selected WAL tail identity changed") {
		t.Fatalf("ordinary startup error: %v", err)
	}
	beforeReference := upgradeFiles(t, refDir)
	var exported bytes.Buffer
	if err := exportStopped(ctx, refDir, &exported); err != nil {
		t.Fatal(err)
	}
	if exported.String() != upgradeOrdered {
		t.Fatalf("copied retained export: %q", &exported)
	}
	if !reflect.DeepEqual(beforeReference, upgradeFiles(t, refDir)) {
		t.Fatal("export changed the retained data directory")
	}
	corrupt := t.TempDir()
	if err := os.CopyFS(corrupt, os.DirFS(refDir)); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(corrupt, a.Tail), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{0xff}, 0)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	want := "selected WAL suffix checksum mismatch"
	if err := exportStopped(ctx, corrupt, io.Discard); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("export corrupt retained copy: %v", err)
	}
	badVerification := func(*retained) error {
		return errors.New("corrupt copy reached comparison")
	}
	if _, err := openRetainedChecked(ctx, corrupt, badVerification); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("recover corrupt retained copy: %v", err)
	}

	binary := filepath.Join(t.TempDir(), "bog")
	buildCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	refPath := filepath.Join(t.TempDir(), "reference.ndjson")
	if err := os.WriteFile(refPath, exported.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	// Use an occupied address so binding first would produce a listen error
	// instead of the required row mismatch. Retry on the same copy.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if occupied != nil {
			if err := occupied.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	addr := occupied.Addr().String()
	badRef := filepath.Join(t.TempDir(), "changed.ndjson")
	changed := strings.Replace(exported.String(), "réessai", "changed", 1)
	if err := os.WriteFile(badRef, []byte(changed), 0600); err != nil {
		t.Fatal(err)
	}
	attempt, stopAttempt := context.WithTimeout(ctx, 5*time.Second)
	defer stopAttempt()
	out, err := exec.CommandContext(attempt, binary, "-data-dir", copyDir, "-addr", addr,
		"-verify-upgrade-from", badRef).CombinedOutput()
	if err == nil || attempt.Err() != nil || !strings.Contains(string(out), "verification mismatch at row 2") ||
		strings.Contains(string(out), "verified_rows") || strings.Contains(string(out), "listen on") {
		t.Fatalf("mismatched startup: %v, output %q", err, out)
	}
	if err := occupied.Close(); err != nil {
		t.Fatal(err)
	}
	occupied = nil

	p := startChild(t, binary, copyDir, addr, "", "-verify-upgrade-from", refPath)
	client := newServiceClient(addr)
	client.waitReady(t, p)
	query := "/query?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:10Z&limit=10"
	wantRows, err := store.Decode([]byte(upgradeOrdered))
	if err != nil {
		t.Fatal(err)
	}
	requireRetirementPage(t, ctx, client, query, false, wantRows...)
	const newRow = "{\"ts\":\"2026-01-02T00:00:03Z\",\"line\":\"after upgrade\"}\n"
	client.expect(t, http.MethodPost, "/ingest", newRow, http.StatusNoContent)
	p.stop(t)
	if got := p.logs.String(); got != "{\"verified_rows\":5}\n" {
		t.Fatalf("verified startup output: %q", got)
	}

	p = startChild(t, binary, copyDir, addr, "")
	client.waitReady(t, p)
	wantRows, err = store.Decode([]byte(upgradeOrdered + newRow))
	if err != nil {
		t.Fatal(err)
	}
	requireRetirementPage(t, ctx, client, query, false, wantRows...)
	p.stop(t)
	if !reflect.DeepEqual(beforeSource, upgradeFiles(t, dir)) {
		t.Fatal("upgrade changed the original data directory")
	}
}

func TestCompareUpgradeRows(t *testing.T) {
	const row = `{"ts":"2026-01-02T00:00:00Z","line":"réessai\n"}`
	actual, err := decodeUpgradeRow([]byte(row))
	if err != nil {
		t.Fatal(err)
	}
	ioErr := errors.New("reference read failed")
	for _, tt := range []struct {
		name, input, want string
		readError         bool
	}{
		{name: "equal with offset and escape", input: `{"line":"r\u00e9essai\u000a","ts":"2026-01-01T16:00:00-08:00"}`},
		{name: "timestamp differs", input: strings.Replace(row, "00:00:00Z", "00:00:01Z", 1), want: "at row 1: timestamps differ"},
		{name: "line differs", input: strings.Replace(row, "réessai", "reessai", 1), want: "at row 1: lines differ"},
		{name: "missing", want: "at row 1: reference ended"},
		{name: "extra", input: row + "\n" + row, want: "at row 2: reference has an extra row"},
		{name: "blank trailing row", input: row + "\n\n", want: "at row 2: malformed"},
		{name: "trailing JSON", input: row + "{}", want: "at row 1: malformed"},
		{name: "duplicate key", input: strings.Replace(row, "{", `{"line":"ignored",`, 1), want: "at row 1: malformed"},
		{name: "unknown key", input: strings.Replace(row, "{", `{"other":"ignored",`, 1), want: "at row 1: malformed"},
		{name: "null", input: strings.Replace(row, `"réessai\n"`, "null", 1), want: "at row 1: malformed"},
		{name: "invalid UTF-8", input: strings.Replace(row, "réessai", "\xff", 1), want: "at row 1: malformed"},
		{name: "unpaired surrogate", input: strings.Replace(row, "réessai", `\ud800`, 1), want: "at row 1: malformed"},
		{name: "read failure after row", input: row + "\n", readError: true, want: "reference row 2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var input io.Reader = strings.NewReader(tt.input)
			if tt.readError {
				input = io.MultiReader(input, iotest.ErrReader(ioErr))
			}
			got, err := compareUpgradeRows(t.Context(), input, func(visit func(backup.Row) error) error {
				return visit(backup.Row{Row: actual})
			})
			if tt.want == "" {
				if err != nil || got != 1 {
					t.Fatalf("compared %d rows: %v", got, err)
				}
				return
			}
			if got != 0 || err == nil || !strings.Contains(err.Error(), tt.want) || tt.readError && !errors.Is(err, ioErr) {
				t.Fatalf("compared %d rows: %v, want %q", got, err, tt.want)
			}
		})
	}
	if err := writeUpgradeResult(upgradeErrorWriter{ioErr}, 1); !errors.Is(err, ioErr) {
		t.Fatalf("verification stdout failure: %v", err)
	}
}

func TestUpgradeFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-export-stopped", "-verify-upgrade-from", "file"},
		{"-export-stopped", "-check-storage"},
		{"-verify-upgrade-from", "file", "-check-storage"},
		{"-verify-upgrade-from="},
	} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
}

func appendUpgradeBatch(appendBatch func([]byte, []store.Row) error, payload string) error {
	rows, err := store.DecodeIngest([]byte(payload))
	if err != nil {
		return err
	}
	return appendBatch([]byte(payload), rows)
}

func appendTornUpgradeTail(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(f, "torn frame")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
}

func upgradeFiles(t *testing.T, path string) map[string]string {
	t.Helper()
	files := make(map[string]string)
	root := os.DirFS(path)
	if err := fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			files[name] = "directory"
			return nil
		}
		data, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		files[name] = string(data)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return files
}

type upgradeErrorWriter struct{ err error }

func (w upgradeErrorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestStoppedOperationsRefuseMultiVolume(t *testing.T) {
	a, b := privateDataDir(t), privateDataDir(t)
	storage, err := openExpandedStorage(t.Context(), a, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.close(t.Context()); err != nil {
		t.Fatal(err)
	}
	binary := buildVolumeTestBinary(t)
	_, client := startupTestAddress(t)
	for _, op := range []struct {
		name, operation string
		flags           []string
	}{
		{"export", "stopped export", []string{"-export-stopped"}},
		{"verify", "upgrade verification", []string{"-verify-upgrade-from", filepath.Join(t.TempDir(), "missing")}},
	} {
		for _, dir := range []string{a, b} {
			t.Run(op.name+"/"+filepath.Base(filepath.Dir(dir)), func(t *testing.T) {
				msg := runFailingStartup(t, binary, dir, client, 1, op.flags...)
				if !strings.Contains(msg, "multi-volume database") || !strings.Contains(msg, dir) || !strings.Contains(msg, op.operation) {
					t.Fatalf("diagnostic: %q", msg)
				}
			})
		}
	}
}
