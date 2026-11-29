package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestEventPostingsFollowCommittedFrames(t *testing.T) {
	dir := t.TempDir()
	open := func() *Log {
		t.Helper()
		l, err := OpenRuntime(dir, func(l *Log) error { return l.OpenOrdinary(nil) })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := l.Close(); err != nil {
				t.Error(err)
			}
		})
		if err := l.EnableEventSearch(t.Context()); err != nil {
			t.Fatal(err)
		}
		return l
	}

	const raw = `{"ts":"2026-01-02T00:00:01Z","line":"Jan  2 00:00:01 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2"}`
	payload := []byte("\n \t\n" + raw + "\r\n\n" + raw)
	rows, err := store.DecodeIngest(payload)
	if err != nil {
		t.Fatal(err)
	}
	start := rows[0].TS
	end := start.Add(time.Second)
	key := (ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: ingest.Failure}).IndexKey()
	count := func(c *Capture) int {
		t.Helper()
		n := 0
		err := c.EventRuns(start, end, nil, func(run ingest.EventRun) error {
			first, err := run.Seek(key, start, nil)
			if err != nil {
				return err
			}
			for i := first; i < run.Count; i++ {
				p, err := run.Read(i, nil)
				if err != nil {
					return err
				}
				if p.Key != key {
					break
				}
				got, err := run.Load(p, nil)
				if err != nil {
					return err
				}
				if n >= len(rows) || got != rows[n] || p.Ordinal != uint64(n) {
					t.Errorf("row %d = %+v (ordinal %d)", n, got, p.Ordinal)
				}
				n++
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	l := open()
	before := mustCapture(t, l)

	// A failed WAL sync rolls back both the frame and its uncommitted
	// postings. The next attempt can reuse the same byte ranges.
	original := l.f
	l.f = &eventSyncFailure{file: original}
	if err := l.Append(payload, rows); !errors.Is(err, syscall.ENOSPC) || errors.Is(err, ErrUncertain) {
		t.Fatalf("rollback = %v", err)
	}
	l.f = original
	stat, err := l.captures.events.file.(*os.File).Stat()
	if err != nil || stat.Size() != 0 || count(mustCapture(t, l)) != 0 {
		t.Fatalf("rollback left postings: %v, %v", stat, err)
	}

	markerSynced, resume := make(chan error, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	l.syncDir = func() error {
		err := l.dir.Sync()
		markerSynced <- err
		<-resume
		return err
	}
	done := make(chan error, 1)
	go func() { done <- l.Append(payload, rows) }()
	if err := waitCaptureTest(t, markerSynced); err != nil {
		t.Fatal(err)
	}
	during := mustCapture(t, l)
	if got := count(during); got != 0 {
		t.Fatalf("saw %d postings before commit publication", got)
	}
	unblock()
	if err := waitCaptureTest(t, done); err != nil {
		t.Fatal(err)
	}
	if got := count(mustCapture(t, l)); got != 2 || count(before) != 0 || count(during) != 0 {
		t.Fatalf("published posting count = %d", got)
	}

	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, walName), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(writeAll(f, replayTestFrame([]byte(raw))), f.Close()); err != nil {
		t.Fatal(err)
	}
	reopened := open()
	capture := mustCapture(t, reopened)
	if got := count(capture); got != 2 {
		t.Fatalf("recovered postings = %d", got)
	}
}

func TestEventIndexRecoveryClassification(t *testing.T) {
	createFull := &os.PathError{Op: "openat", Path: "spool", Err: syscall.ENOSPC}
	closeFailed := errors.New("spool close failed")
	for _, tc := range []struct {
		name                          string
		createErr, writeErr, closeErr error
		frameErr                      string
		degrade                       bool
	}{
		{name: "create ENOSPC", createErr: createFull, degrade: true},
		{name: "create EACCES", createErr: &os.PathError{Op: "openat", Path: "spool", Err: syscall.EACCES}},
		{name: "stat ENOSPC", createErr: &os.PathError{Op: "stat", Path: "spool", Err: syscall.ENOSPC}},
		{name: "mixed create error", createErr: errors.Join(createFull, closeFailed)},
		{name: "postings ENOSPC", writeErr: syscall.ENOSPC, degrade: true},
		{name: "postings EIO", writeErr: syscall.EIO},
		{name: "mixed postings error", writeErr: errors.Join(syscall.ENOSPC, syscall.EIO)},
		{name: "postings ENOSPC and close failure", writeErr: syscall.ENOSPC, closeErr: closeFailed},
		{name: "postings ENOSPC and close ENOSPC", writeErr: syscall.ENOSPC, closeErr: syscall.ENOSPC},
		{name: "frame read and close ENOSPC", frameErr: "read committed frame header", closeErr: syscall.ENOSPC},
		{name: "frame checksum and close ENOSPC", frameErr: "invalid WAL checksum", closeErr: syscall.ENOSPC},
		{name: "frame decode and close ENOSPC", frameErr: "invalid JSON", closeErr: syscall.ENOSPC},
		{name: "frame ordinals and close ENOSPC", frameErr: "event index frame ordinal mismatch", closeErr: syscall.ENOSPC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			l, err := OpenRuntime(dir, func(l *Log) error { return l.OpenOrdinary(nil) })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := l.Close(); err != nil {
					t.Error(err)
				}
			})
			payload, rows := testBatch(t, "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2")
			for range 2 {
				if err := l.Append(payload, rows); err != nil {
					t.Fatal(err)
				}
			}
			frames, bounds, committed := slices.Clone(l.frames), l.bounds, l.committed
			writeFrame := func(data []byte) {
				t.Helper()
				if _, err := l.f.(*os.File).WriteAt(data, frames[1].Start); err != nil {
					t.Fatal(err)
				}
			}
			switch tc.frameErr {
			case "read committed frame header":
				if err := l.f.Truncate(frames[1].Start); err != nil {
					t.Fatal(err)
				}
			case "invalid WAL checksum":
				damaged := replayTestFrame(payload)
				damaged[len(damaged)-1] ^= 1
				writeFrame(damaged)
			case "invalid JSON":
				writeFrame(replayTestFrame(bytes.Repeat([]byte("x"), len(payload))))
			case "event index frame ordinal mismatch":
				writeFrame(replayTestFrame(bytes.Repeat([]byte(" "), len(payload))))
			}
			var spool *failingEventSpool
			err = l.enableEventSearch(t.Context(), func() (*eventTail, error) {
				if tc.createErr != nil {
					return nil, eventSpoolCreateError(tc.createErr)
				}
				tail, err := l.openEventTail()
				if err != nil {
					return nil, err
				}
				spool = &failingEventSpool{eventSpool: tail.file, writeErr: tc.writeErr, closeErr: tc.closeErr}
				tail.file = spool
				return tail, nil
			})
			if err == nil || errors.Is(err, ErrEventIndexNoSpace) != tc.degrade {
				t.Fatalf("rebuild = %v, want recoverable = %t", err, tc.degrade)
			}
			for _, cause := range []error{tc.createErr, tc.writeErr, tc.closeErr} {
				if cause != nil && !errors.Is(err, cause) {
					t.Errorf("rebuild = %v, missing %v", err, cause)
				}
			}
			if tc.frameErr != "" && !strings.Contains(err.Error(), tc.frameErr) {
				t.Errorf("rebuild = %v, missing %q", err, tc.frameErr)
			}
			if spool != nil && (spool.closes != 1 || tc.writeErr != nil && spool.writes != 2) {
				t.Fatalf("spool got %d writes and %d closes", spool.writes, spool.closes)
			}
			if !slices.Equal(l.frames, frames) || l.bounds != bounds || l.committed != committed ||
				l.captures.events != nil || l.captures.refs != 1 {
				t.Fatal("failed rebuild published metadata or leaked a capture")
			}
			if staged, err := filepath.Glob(filepath.Join(dir, walStagePrefix+"*")); err != nil || len(staged) != 0 {
				t.Fatalf("spool entries = %v, %v", staged, err)
			}
			if tc.frameErr != "" {
				writeFrame(replayTestFrame(payload))
			}
			if err := l.EnableEventSearch(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, _ := l.EventScanStats(); got != 2 {
				t.Fatalf("retry indexed %d frames, want 2", got)
			}
		})
	}
}

type failingEventSpool struct {
	eventSpool
	writeErr, closeErr error
	writes, closes     int
}

func (s *failingEventSpool) WriteAt(p []byte, offset int64) (int, error) {
	s.writes++
	if s.writes == 2 && s.writeErr != nil {
		n, err := s.eventSpool.WriteAt(p[:len(p)/2], offset)
		if err != nil {
			return n, err
		}
		return n, s.writeErr
	}
	return s.eventSpool.WriteAt(p, offset)
}

func (s *failingEventSpool) Close() error {
	s.closes++
	return errors.Join(s.eventSpool.Close(), s.closeErr)
}

type eventSyncFailure struct {
	file
	failed bool
}

func (f *eventSyncFailure) Sync() error {
	if !f.failed {
		f.failed = true
		return syscall.ENOSPC
	}
	return f.file.Sync()
}
