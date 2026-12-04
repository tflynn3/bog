package wal

import (
	"bytes"
	"errors"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"

	"bog/internal/store"
)

func makeBulkGroup(t *testing.T, l *Log, size int) []*appendRequest {
	t.Helper()
	wire := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"` + strings.Repeat("log ", 34) + `"}` + "\n")
	batch, err := store.DecodeValidatedBatch(bytes.Repeat(wire, 1000))
	if err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	opts := l.prepareOptions()
	l.mu.Unlock()
	group := make([]*appendRequest, size)
	for i := range group {
		prepared, err := prepareValidatedFrames(batch, opts)
		if err != nil {
			t.Fatal(err)
		}
		group[i] = &appendRequest{preparedBatch: prepared, needsIndexes: true, done: make(chan error, 1)}
	}
	return group
}

func TestRefillWriteDoesNotAdvanceCapture(t *testing.T) {
	for _, test := range []struct {
		name, failureStage string
		failSecond         bool
	}{
		{name: "select whole group"},
		{name: "roll back a sync failure", failureStage: "wal_sync"},
		{name: "roll back a partial prefix", failureStage: "wal_write"},
		{name: "roll back a partial second prefix", failureStage: "wal_write", failSecond: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			appendSearchLine(t, l, "seed")
			before := mustCapture(t, l)
			group := makeBulkGroup(t, l, 8)
			defer func() {
				for _, req := range group {
					req.release()
				}
			}()
			commit := func() {
				l.mu.Lock()
				var write groupWrite
				prefix := l.prepareRefillWrite(&write, group[:1])
				l.mu.Unlock()
				if !write.fenced {
					t.Fatal("bulk prefix did not get the writer fence")
				}
				defer l.ioMu.Unlock()
				if test.failureStage == "wal_write" && !test.failSecond {
					f := l.f.(*os.File)
					l.f = &groupFile{File: f, failWrite: 2}
					defer func() { l.f = f }()
					write.prepare(l, prefix)
					if write.err == nil || write.count != 0 {
						t.Fatalf("partially written prefix = %d frames, %v", write.count, write.err)
					}
					stage, err := l.appendGroup(group, groupDigest{}, write)
					if stage != test.failureStage || err != write.err {
						t.Fatalf("append after a partial write = %s, %v", stage, err)
					}
					return
				}
				write.prepare(l, prefix)
				if write.err != nil || write.count != 1 {
					t.Fatalf("speculative prefix: %d frames, %v", write.count, write.err)
				}
				if got, err := l.f.Seek(0, io.SeekCurrent); err != nil || got != before.CommittedEnd()+write.bytes {
					t.Fatalf("physical offset after prefix = %d (%v)", got, err)
				}
				if got := mustCapture(t, l); got.CommittedEnd() != before.CommittedEnd() || got.NextOrdinal() != 1 {
					t.Fatal("capture exposed bytes before selection")
				}
				if end, exists, err := committedEnd(l.dir, before.CommittedEnd()+write.bytes); err != nil || !exists || end != before.CommittedEnd() {
					t.Fatalf("marker after speculative write = %d (%v)", end, err)
				}
				l.mu.Lock()
				next := l.prepareRefillWrite(&write, group[:7])
				l.mu.Unlock()
				if test.failSecond {
					f := l.f.(*os.File)
					l.f = &groupFile{File: f, failWrite: 3}
					defer func() { l.f = f }()
					// Dispatch with the second speculative write pending. Its
					// error must prevent selection and roll back both prefixes.
					write.start(l, next)
					stage, err := l.appendGroup(group, groupDigest{}, write)
					if stage != test.failureStage || err == nil || !strings.Contains(err.Error(), "injected later frame failure") || errors.Is(err, ErrUncertain) {
						t.Fatalf("append after a partial second write = %s, %v", stage, err)
					}
					return
				}
				write.prepare(l, next)
				if write.err != nil || write.count != 7 || write.chunks != 2 {
					t.Fatalf("second speculative prefix: %d frames, %d chunks, %v", write.count, write.chunks, write.err)
				}
				if got, err := l.f.Seek(0, io.SeekCurrent); err != nil || got != before.CommittedEnd()+write.bytes {
					t.Fatalf("physical offset after second prefix = %d (%v)", got, err)
				}
				if test.failureStage == "wal_sync" {
					f := l.f
					l.f = &eventSyncFailure{file: f}
					defer func() { l.f = f }()
				}
				stage, err := l.appendGroup(group, groupDigest{}, write)
				if test.failureStage == "wal_sync" && (stage != "wal_sync" || !errors.Is(err, syscall.ENOSPC) || errors.Is(err, ErrUncertain)) ||
					test.failureStage == "" && err != nil {
					t.Fatalf("append = %s, %v", stage, err)
				}
			}
			commit()
			want := uint64(8001)
			if test.failureStage != "" {
				want = 1
				if got, err := l.f.Seek(0, io.SeekEnd); err != nil || got != before.CommittedEnd() {
					t.Fatalf("physical end after rollback = %d (%v)", got, err)
				}
			}
			if got := mustCapture(t, l); got.NextOrdinal() != want || before.NextOrdinal() != 1 {
				t.Fatalf("captured %d rows, want %d, predecessor %d", got.NextOrdinal(), want, before.NextOrdinal())
			}
			closeLog(t, l)
			reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			if got := mustCapture(t, reopened).NextOrdinal(); got != want {
				t.Fatalf("recovered %d rows, want %d", got, want)
			}
		})
	}
}

func TestBulkMarkerExchangeAndUncertainDirectorySync(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	run := func() error {
		group := makeBulkGroup(t, l, 4)
		l.mu.Lock()
		l.initCond()
		l.queue, l.running = group, true
		l.mu.Unlock()
		go l.run()
		var err error
		for _, req := range group {
			err = errors.Join(err, waitCaptureTest(t, req.done))
		}
		l.ioMu.Lock()
		l.ioMu.Unlock()
		l.mu.Lock()
		for l.running {
			l.cond.Wait()
		}
		l.mu.Unlock()
		return err
	}
	identity := func(name string) uint64 {
		t.Helper()
		info, err := l.root.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		return info.Sys().(*syscall.Stat_t).Ino
	}
	original := identity(markerName)
	if err := l.root.Chmod(markerName, 0644); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if l.appendSelector.unsupported {
		t.Skip("filesystem does not support atomic name exchange")
	}
	spare := l.appendSelector.spare
	if got := identity(spare); got != original {
		t.Fatalf("detached inode = %d, want %d", got, original)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if got := identity(markerName); got != original || l.appendSelector.spare != spare {
		t.Fatalf("second selection did not use detached marker: inode=%d stage=%q", got, l.appendSelector.spare)
	}
	if info, err := l.root.Stat(markerName); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("reused marker has unexpected permissions: %v (%v)", info, err)
	}
	before := mustCapture(t, l)
	l.syncDir = func() error { return syscall.EIO }
	if err := run(); !errors.Is(err, ErrUncertain) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("directory sync failure = %v", err)
	}
	if got := l.LastCommitOutcome(); got.State != CommitUncertain || got.Operation != "marker_sync" {
		t.Fatalf("directory sync outcome = %+v", got)
	}
	if c, err := l.Capture(t.Context()); !errors.Is(err, ErrUncertain) {
		if c != nil {
			err = errors.Join(err, c.Release())
		}
		t.Fatalf("capture after uncertain selection: %v", err)
	}
	if before.NextOrdinal() != 8000 {
		t.Fatalf("outstanding capture changed: %d", before.NextOrdinal())
	}
	closeLog(t, l)
	reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	// The exchange reached the namespace in this process. Recovery chooses
	// the exact whole group named by the canonical marker, then cleans stage.
	if got := mustCapture(t, reopened).NextOrdinal(); got != 12000 {
		t.Fatalf("recovered %d rows, want 12000", got)
	}
	if _, err := reopened.root.Stat(spare); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("private predecessor survived recovery: %v", err)
	}
}
