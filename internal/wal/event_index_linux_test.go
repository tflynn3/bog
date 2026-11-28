package wal

import (
	"errors"
	"os"
	"path/filepath"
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
	stat, err := l.captures.events.file.Stat()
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
