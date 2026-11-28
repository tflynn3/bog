package wal

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func openLiveTestLog(t *testing.T, dir string) *Log {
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
	return l
}

func subscribeLive(t *testing.T, l *Log) *LiveSubscription {
	t.Helper()
	s, err := l.SubscribeLive()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func expectLiveRows(t *testing.T, s *LiveSubscription, rows []store.Row) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for i, want := range rows {
		got, err := s.Next(ctx)
		if err != nil || got != want {
			t.Fatalf("row %d: got timestamp %s, %d line bytes, error %v; want timestamp %s and %d line bytes (exact match: %t)",
				i, got.TS, len(got.Line), err, want.TS, len(want.Line), got.Line == want.Line)
		}
	}
}

func TestLiveRegistrationDuringCommit(t *testing.T) {
	dir := t.TempDir()
	seed := openLiveTestLog(t, dir)
	p, rows := testBatch(t, "seed")
	if err := seed.Append(p, rows); err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	l := openLiveTestLog(t, dir)
	early := subscribeLive(t, l)
	if err := l.Append([]byte(`{"ts":"bad","line":"reject"}`), rows); err == nil {
		t.Fatal("accepted invalid batch")
	}

	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	syncDir := l.syncDir
	l.syncDir = func() error {
		close(entered)
		<-release
		return syncDir()
	}
	a, ar := testBatch(t, "duplicate")
	b := []byte(string(a) + "\n" + `{"ts":"2024-01-01T01:00:00.123456789+01:00","line":"  <raw>\r\n&雪\t  "}`)
	br, err := store.DecodeIngest(b)
	if err != nil {
		t.Fatal(err)
	}
	want := append(slices.Clone(ar), br...)
	group := []*appendRequest{
		{payload: a, rows: ar, done: make(chan error, 1)},
		{payload: b, rows: br, done: make(chan error, 1)},
	}
	l.mu.Lock()
	l.initCond()
	l.queue, l.running = group, true
	l.mu.Unlock()
	go l.run()
	waitCaptureTest(t, entered)
	during := subscribeLive(t, l)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	if _, err := during.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		cancel()
		t.Fatalf("before durable commit: %v", err)
	}
	cancel()
	resume()
	for _, req := range group {
		if err := waitCaptureTest(t, req.done); err != nil {
			t.Fatal(err)
		}
	}
	ar[0], br[0] = store.Row{}, store.Row{}
	expectLiveRows(t, early, want)
	expectLiveRows(t, during, want)

	late := subscribeLive(t, l)
	l.syncDir = syncDir
	p, rows = testBatch(t, "after registration")
	if err := l.Append(p, rows); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []*LiveSubscription{early, during, late} {
		expectLiveRows(t, sub, rows)
	}
}

func TestLiveSkipsFailedCommits(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		name := "rollback"
		if uncertain {
			name = "uncertain"
		}
		t.Run(name, func(t *testing.T) {
			l := openLiveTestLog(t, t.TempDir())
			sub := subscribeLive(t, l)
			if uncertain {
				l.syncDir = func() error { return syscall.EIO }
			} else {
				l.f = &failingFile{File: l.f.(*os.File), syncFail: true}
			}
			p, rows := testBatch(t, "failed")
			if err := l.Append(p, rows); err == nil || errors.Is(err, ErrUncertain) != uncertain {
				t.Fatalf("failed append: %v", err)
			}
			if uncertain {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if _, err := sub.Next(ctx); !errors.Is(err, ErrUncertain) {
					t.Fatalf("uncertain commit yielded %v", err)
				}
				if _, err := l.SubscribeLive(); !errors.Is(err, ErrUncertain) {
					t.Fatalf("uncertain WAL registered subscriber: %v", err)
				}
				return
			}
			p, rows = testBatch(t, "durable")
			if err := l.Append(p, rows); err != nil {
				t.Fatal(err)
			}
			expectLiveRows(t, sub, rows)
		})
	}
}

func TestLiveOverflowAndAdmission(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	slow, fast := subscribeLive(t, l), subscribeLive(t, l)
	p, rows := testBatch(t, strings.Repeat("x", 3<<20))
	for range 3 {
		if err := l.Append(p, rows); err != nil {
			t.Fatal(err)
		}
		expectLiveRows(t, fast, rows)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := slow.Next(ctx); !errors.Is(err, ErrLiveOverflow) {
		t.Fatalf("overflow: %v", err)
	}
	for range maxLiveSubscribers - 2 {
		subscribeLive(t, l)
	}
	if sub, err := l.SubscribeLive(); !errors.Is(err, ErrLiveCapacity) || sub != nil {
		t.Fatalf("subscriber limit: %p, %v", sub, err)
	}
	slow.Close()
	slow.Close()
	subscribeLive(t, l)
}

func TestLiveNextCancellationAndClose(t *testing.T) {
	for _, stop := range []string{"cancel", "subscription", "WAL"} {
		t.Run(stop, func(t *testing.T) {
			l := openLiveTestLog(t, t.TempDir())
			sub := subscribeLive(t, l)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := sub.Next(ctx)
				done <- err
			}()
			want := io.EOF
			switch stop {
			case "cancel":
				want = context.Canceled
				cancel()
			case "subscription":
				sub.Close()
			case "WAL":
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := waitCaptureTest(t, done); !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
}
