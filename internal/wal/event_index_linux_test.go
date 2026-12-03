package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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
	key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: ingest.Failure}}).TailIndexKey()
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

func TestEventPostingVectorsAcrossFourGiB(t *testing.T) {
	const boundary = int64(1) << 32
	for _, tc := range []struct {
		name   string
		offset int64
	}{
		{"crosses", boundary - walEventPostingSize},
		{"at", boundary},
		{"above", boundary + 2*walEventPostingSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "postings")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			})
			prefix := bytes.Repeat([]byte{0xce}, 8*walEventPostingSize)
			if _, err := f.WriteAt(prefix, 0); err != nil {
				t.Fatal(err)
			}
			guard := bytes.Repeat([]byte{0xa7}, walEventPostingSize)
			if _, err := f.WriteAt(guard, tc.offset-int64(len(guard))); err != nil {
				t.Fatal(err)
			}
			writer := eventTailWriter{tail: &eventTail{file: f}}
			var vectors [][]byte
			var frames []Frame
			for i, count := range []int{2, 1, 3} {
				frame := Frame{
					FirstOrdinal: uint64(i * 10), NextOrdinal: uint64(i*10 + count),
					MinTime: time.Unix(-51, 0).UTC(), shortEventTimes: i%2 == 0, eventCount: count,
				}
				postings := make([]ingest.Posting, count)
				for j := range postings {
					postings[j] = ingest.Posting{
						Key: uint64(i*10 + j + 1), Ordinal: uint64(j),
						Seconds: -51, Nanos: uint32(j), Offset: uint32(j * 125), Aux: 125, Check: 42,
					}
				}
				vector := make([]byte, count*int(frame.eventPostingSize()))
				if err := encodeFrameEventPostings(vector, &frame, postings); err != nil {
					t.Fatal(err)
				}
				vectors = append(vectors, vector)
				frames = append(frames, frame)
			}
			if err := writer.writePreparedGroup(vectors, tc.offset); err != nil {
				t.Fatal(err)
			}
			offset := tc.offset
			for i, vector := range vectors {
				frame := &frames[i]
				frame.eventBase = offset
				for j := range frame.eventCount {
					got, err := readFrameEventPosting(f, frame, j)
					want := ingest.Posting{
						Key: uint64(i*10 + j + 1), Ordinal: uint64(i*10 + j),
						Seconds: -51, Nanos: uint32(j), Offset: uint32(j * 125), Aux: 125, Check: 42,
					}
					if err != nil || got != want {
						t.Fatalf("posting at %d, index %d = %+v, %v, want %+v", offset, j, got, err, want)
					}
				}
				offset += int64(len(vector))
			}
			for _, earlier := range []struct {
				offset int64
				want   []byte
			}{{0, prefix}, {tc.offset - int64(len(guard)), guard}} {
				got := make([]byte, len(earlier.want))
				if _, err := f.ReadAt(got, earlier.offset); err != nil || !bytes.Equal(got, earlier.want) {
					t.Fatalf("earlier bytes at %d = %x, %v", earlier.offset, got, err)
				}
			}
			stat, err := f.Stat()
			if err != nil || stat.Size() != offset {
				t.Fatalf("spool end = %v, %v, want %d", stat, err, offset)
			}
			copied := eventTailWriter{tail: writer.tail, next: offset}
			source := captureLease{events: writer.tail, eventEnd: offset}
			if err := copySuffixPostings(t.Context(), frames, &source, &copied, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			for i, frame := range frames {
				got := make([]byte, len(vectors[i]))
				if frame.eventBase != offset {
					t.Fatalf("rebased frame %d offset = %d, want %d", i, frame.eventBase, offset)
				}
				if _, err := f.ReadAt(got, offset); err != nil || !bytes.Equal(got, vectors[i]) {
					t.Fatalf("rebased frame %d differs from original: %v", i, err)
				}
				offset += int64(len(got))
			}
			if copied.next != offset {
				t.Fatalf("rebased spool end = %d, want %d", copied.next, offset)
			}
		})
	}
}

func TestPreparedEventPostingTimestampWidths(t *testing.T) {
	const maxDelta = time.Duration(^uint32(0))
	for _, tc := range []struct {
		name  string
		span  time.Duration
		short bool
	}{
		{"same timestamp", 0, true},
		{"crosses epoch", time.Second, true},
		{"maximum short delta", maxDelta, true},
		{"first wide delta", maxDelta + 1, false},
		{"long backfill interval", 100 * 365 * 24 * time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const line = "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2"
			const record = `{"ts":"%s","line":%q}` + "\n"
			first := time.Unix(-1, 999_999_999).UTC()
			last := first.Add(tc.span)
			payload := fmt.Appendf(nil, record, last.Format(time.RFC3339Nano), line)
			payload = fmt.Appendf(payload, record, first.Format(time.RFC3339Nano), line)
			validated, err := store.DecodeValidatedBatch(payload)
			if err != nil {
				t.Fatal(err)
			}
			batch, err := new(Log).prepareValidatedBatch(validated, prepareOptions{events: true})
			if err != nil {
				t.Fatal(err)
			}
			defer batch.release()
			f := &batch.frame
			if len(batch.postings) == 0 || f.shortEventTimes != tc.short {
				t.Fatalf("posting bytes = %d, short = %t, want %t", len(batch.postings), f.shortEventTimes, tc.short)
			}
			key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication}, SourceIP: "192.0.2.10"}).TailIndexKey()
			input := bytes.NewReader(batch.postings)
			var matched []ingest.Posting
			for i := range len(batch.postings) / int(f.eventPostingSize()) {
				p, err := readFrameEventPosting(input, f, i)
				if err != nil {
					t.Fatal(err)
				}
				if p.Key == key {
					matched = append(matched, p)
				}
			}
			if len(matched) != 2 || !matched[0].Time().Equal(first) || !matched[1].Time().Equal(last) {
				t.Fatalf("postings = %+v, want times %s and %s", matched, first, last)
			}
			if tc.span == 0 && (matched[0].Ordinal != 0 || matched[1].Ordinal != 1) ||
				tc.span != 0 && (matched[0].Ordinal != 1 || matched[1].Ordinal != 0) {
				t.Fatalf("posting order = %+v", matched)
			}
		})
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
			attempts := 1
			if tc.degrade {
				attempts = 3
			}
			for range attempts {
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

func TestEventIndexPublicationDuringRawCaptures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cancel   bool
		closeErr error
	}{
		{name: "publish"},
		{name: "cancel after final write", cancel: true},
		{name: "cancel with cleanup failure", cancel: true, closeErr: syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := OpenRuntime(t.TempDir(), func(l *Log) error { return l.OpenOrdinary(nil) })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := l.Close(); err != nil {
					t.Error(err)
				}
			})
			payload, rows := testBatch(t, "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2")
			if err := l.Append(payload, rows); err != nil {
				t.Fatal(err)
			}
			raw := append([]byte(magic), replayTestFrame(payload)...)
			before := mustCapture(t, l)
			wrote, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var spool *pausedEventSpool
			done := make(chan error, 1)
			go func() {
				done <- l.enableEventSearch(ctx, func() (*eventTail, error) {
					tail, err := l.openEventTail()
					if err != nil {
						return nil, err
					}
					spool = &pausedEventSpool{eventSpool: tail.file, wrote: wrote, resume: resume, closeErr: tc.closeErr}
					tail.file = spool
					return tail, nil
				})
			}()
			select {
			case err := <-done:
				t.Fatalf("rebuild exited before writing the spool: %v", err)
			case <-wrote:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for the spool write")
			}

			// Acquire a raw snapshot while rebuild I/O is deliberately blocked.
			type result struct {
				capture *Capture
				err     error
			}
			acquired := make(chan result)
			go func() {
				c, err := l.Capture(t.Context())
				select {
				case acquired <- result{c, err}:
				case <-t.Context().Done():
					if c != nil {
						// The test may already have timed out waiting for us.
						if err := c.Release(); err != nil {
							t.Error(err)
						}
					}
				}
			}()
			during := waitCaptureTest(t, acquired)
			if during.err != nil {
				t.Fatal(during.err)
			}
			defer func() {
				if err := during.capture.Release(); err != nil {
					t.Error(err)
				}
			}()
			checkCapture(t, during.capture, raw, 1)
			if frames, rowBytes := l.EventScanStats(); frames != 0 || rowBytes != 0 {
				t.Fatalf("unpublished scan bounds = %d, %d", frames, rowBytes)
			}

			start := rows[0].TS
			end := start.Add(time.Second)
			scanned, scanDone := make(chan store.Row, 1), make(chan error, 1)
			keepReading := make(chan struct{})
			finishScan := sync.OnceFunc(func() { close(keepReading) })
			defer finishScan()
			go func() {
				scanDone <- during.capture.Scan(start, end, func(Frame) (bool, error) { return true, nil },
					func(_ uint64, row store.Row) error {
						scanned <- row
						<-keepReading
						return nil
					})
			}()
			if got := waitCaptureTest(t, scanned); got != rows[0] {
				t.Fatalf("row during rebuild = %+v, want %+v", got, rows[0])
			}
			if tc.cancel {
				cancel()
			}
			unblock()
			err = waitCaptureTest(t, done)
			if tc.cancel {
				if tc.closeErr == nil && err != context.Canceled {
					t.Fatalf("canceled rebuild = %v", err)
				}
				if tc.closeErr != nil && (!errors.Is(err, context.Canceled) || !errors.Is(err, tc.closeErr) ||
					errors.Is(err, ErrEventIndexNoSpace)) {
					t.Fatalf("canceled rebuild with failed cleanup = %v", err)
				}
				if !spool.closed {
					t.Fatal("canceled rebuild left the spool open")
				}
				canceled := mustCapture(t, l)
				if n, size := canceled.EventScanStats(); n != 0 || size != 0 || canceled.lease.events != nil {
					t.Fatalf("canceled rebuild published spool or bounds (%d, %d)", n, size)
				}
				if err := l.EnableEventSearch(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			finishScan()
			if err := waitCaptureTest(t, scanDone); err != nil {
				t.Fatal(err)
			}

			for _, c := range []*Capture{before, during.capture} {
				checkCapture(t, c, raw, 1)
				if n, size := c.EventScanStats(); n != 0 || size != 0 || c.lease.events != nil || c.lease.frames[0].eventCount != 0 {
					t.Fatalf("old snapshot picked up event postings or bounds (%d, %d)", n, size)
				}
			}
			current := mustCapture(t, l)
			checkCapture(t, current, raw, 1)
			if n, size := current.EventScanStats(); n != 1 || size != len(payload) {
				t.Fatalf("published scan bounds = %d, %d", n, size)
			}
			seen := 0
			key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication}}).TailIndexKey()
			if err := current.EventRuns(start, end, nil, func(run ingest.EventRun) error {
				seen++
				first, err := run.Seek(key, start, nil)
				if err != nil {
					return err
				}
				p, err := run.Read(first, nil)
				if err != nil {
					return err
				}
				got, err := run.Load(p, nil)
				if err == nil && (p.Key != key || p.Ordinal != 0 || got != rows[0]) {
					return errors.New("indexed locator does not match the committed row")
				}
				return err
			}); err != nil || seen != 1 {
				t.Fatalf("published runs = %d, %v", seen, err)
			}
		})
	}
}

type pausedEventSpool struct {
	eventSpool
	wrote    chan<- struct{}
	resume   <-chan struct{}
	closeErr error
	closed   bool
}

func (s *pausedEventSpool) WriteAt(p []byte, offset int64) (int, error) {
	n, err := s.eventSpool.WriteAt(p, offset)
	close(s.wrote)
	<-s.resume
	return n, err
}

func (s *pausedEventSpool) Close() error {
	s.closed = true
	return errors.Join(s.eventSpool.Close(), s.closeErr)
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

func TestEventCandidateRunsPruneUnrelatedKeysAndPinBackfill(t *testing.T) {
	l, err := OpenRuntime(t.TempDir(), func(l *Log) error { return l.OpenOrdinary(nil) })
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
	appendEvent := func(payload string) store.Row {
		t.Helper()
		rows, err := store.DecodeIngest([]byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Append([]byte(payload), rows); err != nil {
			t.Fatal(err)
		}
		return rows[0]
	}
	appendEvent(`{"ts":"2026-01-02T00:01:00Z","line":"type=ADD_USER id=1 addr=192.0.2.1 res=success"}`)
	held := mustCapture(t, l)
	backfill := appendEvent(`{"ts":"2026-01-02T00:00:00Z","line":"type=ADD_USER id=2 addr=2001:0DB8:0::2 res=success"}`)
	current := mustCapture(t, l)
	if current.Ordered() || !current.lease.times.covers(2) {
		t.Fatal("test did not publish a backdated frame into the time runs")
	}
	start, end := backfill.TS, backfill.TS.Add(time.Minute)
	find := func(c *Capture, ip string) (runs int, found []store.Row) {
		t.Helper()
		filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.AccountChange}, SourceIP: ip}
		work := store.NewQueryWork(t.Context(), 2048)
		err := c.EventCandidateRuns(t.Context(), start, end, filter.TailIndexKey(), work, func(run ingest.EventRun) error {
			runs++
			cursor, err := run.Candidates(t.Context(), filter.TailIndexKey(), start, end, work)
			if err != nil {
				return err
			}
			for {
				p, ok, err := cursor.Next()
				if err != nil || !ok {
					return err
				}
				row, err := run.Load(p, work)
				if err != nil {
					return err
				}
				if p.Ordinal != 1 {
					t.Fatalf("backdated posting has ordinal %d, want 1", p.Ordinal)
				}
				found = append(found, row)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return runs, found
	}
	if runs, rows := find(held, "2001:db8::2"); runs != 0 || len(rows) != 0 {
		t.Fatalf("held capture = %d runs, %+v", runs, rows)
	}
	if runs, rows := find(current, "2001:db8::3"); runs != 0 || len(rows) != 0 {
		t.Fatalf("unrelated key searched %d runs, %+v", runs, rows)
	}
	if runs, rows := find(current, "192.0.2.1"); runs != 0 || len(rows) != 0 {
		t.Fatalf("end-boundary key searched %d runs, %+v", runs, rows)
	}
	if runs, rows := find(current, "2001:db8::2"); runs != 1 || !slices.Equal(rows, []store.Row{backfill}) {
		t.Fatalf("current capture = %d runs, %+v", runs, rows)
	}
}

func TestEventSpoolRoundTripsFrameRelativeLocators(t *testing.T) {
	f := Frame{FirstOrdinal: 1 << 33, NextOrdinal: (1 << 33) + 2}
	posts := []ingest.Posting{
		{Key: 123, Seconds: -62135596800, Nanos: 47, Aux: store.MaxBatch, Check: 0xfedcba98},
		{Key: ingest.SourceIPKeyBit | 123, Ordinal: 1, Seconds: 253402300799, Nanos: 999999998,
			Offset: store.MaxBatch - 1, Aux: 1, Check: 0x12345678},
	}
	var dst bytes.Buffer
	if err := writeFrameEventPostings(&dst, &f, posts); err != nil {
		t.Fatal(err)
	}
	if dst.Len() != len(posts)*walEventPostingSize || !f.eventIPs.contains(eventIPProbe(posts[1].Key)) {
		t.Fatal("invalid spool size or address summary")
	}
	for i, want := range posts {
		want.Ordinal += f.FirstOrdinal
		got, err := readFrameEventPosting(bytes.NewReader(dst.Bytes()), &f, i)
		if err != nil || got != want {
			t.Fatalf("posting %d = %+v, %v, want %+v", i, got, err, want)
		}
	}
}

func TestPreparedEventSpoolRetainsPostingOrder(t *testing.T) {
	postings := make([]ingest.Posting, maxPreparedPostings)
	for i := range postings {
		key := uint64(i*13%271) * 0x9e3779b97f4a7c15
		if i%3 == 0 {
			key = ingest.SourceIPKeyBit | 17
		}
		postings[i] = ingest.Posting{Key: key, Ordinal: uint64(i), Seconds: int64(i / 8), Aux: 1}
	}
	frame := Frame{NextOrdinal: uint64(len(postings)), Ordered: true}
	want := slices.Clone(postings)
	ingest.SortPostings(want)
	var expected bytes.Buffer
	if err := writeFrameEventPostings(&expected, &frame, want); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, expected.Len())
	if err := encodePreparedEventPostings(data, &frame, postings); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, expected.Bytes()) {
		t.Fatal("prepared postings differ from the ordered spool encoding")
	}
}

func TestGroupedEventSpoolAcrossFallback(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	if err := l.EnableEventSearch(t.Context()); err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"ts":"2026-01-02T00:00:00Z","line":"type=ADD_USER id=1 addr=192.0.2.1 res=success"}`)
	batch, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	before := mustCapture(t, l)
	spool := l.captures.events.file
	run := func(wantErr error) {
		t.Helper()
		var group []*appendRequest
		defer func() {
			for _, req := range group {
				req.release()
			}
		}()
		options := l.prepareOptions()
		for i := range 5 {
			options.events = i != 2 // Rebuild one frame between two prepared runs.
			// Mix the results of eager preparation with an index that
			// the selected group builds while its WAL is being synced.
			prepare := l.prepareValidatedBatch
			if i == 4 {
				prepare = prepareValidatedFrames
			}
			b, err := prepare(batch, options)
			if err != nil {
				t.Fatal(err)
			}
			group = append(group, &appendRequest{preparedBatch: b, needsIndexes: i == 4})
		}
		l.ioMu.Lock()
		op, err := l.appendGroup(group)
		l.ioMu.Unlock()
		if !errors.Is(err, wantErr) || errors.Is(err, ErrUncertain) {
			t.Fatalf("append group at %s = %v, want %v", op, err, wantErr)
		}
	}
	l.captures.events.file = &failingEventSpool{eventSpool: spool, writeErr: syscall.ENOSPC}
	run(syscall.ENOSPC)
	l.captures.events.file = spool
	afterFailure := mustCapture(t, l)
	info, err := spool.(*os.File).Stat()
	if err != nil {
		t.Fatal(err)
	}
	if afterFailure.NextOrdinal() != 1 || info.Size() != before.lease.eventEnd {
		t.Fatalf("posting failure left %d visible rows and %d spool bytes", afterFailure.NextOrdinal(), info.Size())
	}
	run(nil)
	after := mustCapture(t, l)
	want := batch.Rows()[0]
	key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.AccountChange}}).TailIndexKey()
	ordinal := uint64(0)
	err = after.EventRuns(want.TS, want.TS.Add(time.Second), nil, func(run ingest.EventRun) error {
		index, err := run.Seek(key, want.TS, nil)
		if err != nil {
			return err
		}
		p, err := run.Read(index, nil)
		if err != nil {
			return err
		}
		row, err := run.Load(p, nil)
		if err == nil && (row != want || p.Key != key || p.Ordinal != ordinal) {
			t.Errorf("posting %d resolved to row %+v at ordinal %d", ordinal, row, p.Ordinal)
		}
		ordinal++
		return err
	})
	if err != nil || ordinal != 6 || before.NextOrdinal() != 1 {
		t.Fatalf("after retry: %d runs, prior ordinal %d, error %v", ordinal, before.NextOrdinal(), err)
	}
}

func TestDeferredIndexesKeepDurablePublicationTogether(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	if err := l.EnableEventSearch(t.Context()); err != nil {
		t.Fatal(err)
	}
	const ssh = `{"ts":"2026-01-02T00:00:00Z","line":"Jan  2 00:00:00 edge sshd[7]: Accepted password for ana from 2001:0DB8::1 port 2222 ssh2"}` + "\r\n"
	const audit = ` {"line":"type=USER_CMD msg=audit(1767312000:7): auid=1001 cmd=\"echo job7\" addr=2001:0DB8::2 res=success","ts":"2026-01-02T00:00:00Z"}` + "\n\n"
	const count = 1000
	payload := []byte(strings.Repeat(ssh+audit, count/2))
	batch, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	wrote, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	l.captures.events.file = &pausedEventSpool{eventSpool: l.captures.events.file, wrote: wrote, resume: resume}
	sub, err := l.SubscribeLive()
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	done := make(chan error, 1)
	go func() { done <- l.AppendValidated(batch) }()
	waitCaptureTest(t, wrote)
	before := mustCapture(t, l)
	l.mu.Lock()
	livePending := sub.head != nil
	l.mu.Unlock()
	end, _, err := committedEnd(l.dir, before.CommittedEnd())
	if err != nil || end != before.CommittedEnd() || before.NextOrdinal() != 0 || livePending {
		t.Fatalf("publication while indexes were private: marker=%d, ordinal=%d, live=%t, err=%v",
			end, before.NextOrdinal(), livePending, err)
	}
	select {
	case err := <-done:
		t.Fatalf("append returned while postings were private: %v", err)
	default:
	}
	release()
	if err := waitCaptureTest(t, done); err != nil {
		t.Fatal(err)
	}
	after := mustCapture(t, l)
	frames, _ := after.EventScanStats()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var rows [1]store.Row
	n, err := sub.NextBatch(ctx, rows[:])
	if before.NextOrdinal() != 0 || after.NextOrdinal() != count || frames != 1 ||
		err != nil || n != 1 || rows[0] != batch.Rows()[0] {
		t.Fatalf("after commit: prior ordinal=%d, ordinal=%d, event frames=%d, live=%+v (%d, %v)",
			before.NextOrdinal(), after.NextOrdinal(), frames, rows, n, err)
	}
	if after.lease.frames[0].search == nil {
		t.Fatal("deferred append omitted the raw search summary")
	}
	want := batch.Rows()
	check := func(c *Capture) {
		t.Helper()
		if c.FrameCount() != 1 || c.NextOrdinal() != count {
			t.Fatalf("captured %d frames through ordinal %d", c.FrameCount(), c.NextOrdinal())
		}
		raw := make([]byte, len(payload))
		if n, err := c.ReadAt(raw, c.lease.frames[0].Start+frameHeader); err != nil || n != len(raw) || !bytes.Equal(raw, payload) {
			t.Fatalf("captured WAL payload: read %d bytes, error %v", n, err)
		}
		start, end := want[0].TS, want[0].TS.Add(time.Second)
		for parity, filter := range []ingest.OCSFFilter{
			{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana"}},
			{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity}, CommandLine: "echo job7"},
		} {
			key := filter.TailIndexKey()
			seen := 0
			err := c.EventCandidateRuns(t.Context(), start, end, key, nil, func(run ingest.EventRun) error {
				cursor, err := run.Candidates(t.Context(), key, start, end, nil)
				if err != nil {
					return err
				}
				for {
					p, ok, err := cursor.Next()
					if err != nil || !ok {
						return err
					}
					ordinal := 2*seen + parity
					row, err := run.Load(p, nil)
					if err != nil {
						return err
					}
					if ordinal >= len(want) || p.Ordinal != uint64(ordinal) || row != want[ordinal] {
						return fmt.Errorf("unexpected posting at %d: %+v, row %+v", ordinal, p, row)
					}
					seen++
				}
			})
			if err != nil || seen != count/2 {
				t.Fatalf("filter %+v returned %d rows: %v", filter, seen, err)
			}
		}
	}
	check(after)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	if err := reopened.EnableEventSearch(t.Context()); err != nil {
		t.Fatal(err)
	}
	check(mustCapture(t, reopened))
}

func TestEventSpoolWritesPreparedFramesInOneChunk(t *testing.T) {
	for _, count := range []int{maxPreparedPostings, maxPreparedPostings + 1} {
		postings := make([]ingest.Posting, count)
		for i := range postings {
			postings[i] = ingest.Posting{
				Key: ingest.SourceIPKeyBit | uint64(i), Ordinal: uint64(i), Aux: 1,
			}
		}
		frame := Frame{FirstOrdinal: 7, NextOrdinal: uint64(7 + count)}
		var dst bytes.Buffer
		writes := 0
		err := writeFrameEventPostings(eventSpoolWriterFunc(func(data []byte) (int, error) {
			want := min(maxPreparedPostings, count-writes*maxPreparedPostings) * walEventPostingSize
			if len(data) != want {
				t.Fatalf("write %d size = %d, want %d", writes, len(data), want)
			}
			writes++
			return dst.Write(data)
		}), &frame, postings)
		if err != nil || dst.Len() != count*walEventPostingSize {
			t.Fatalf("encoded %d bytes for %d postings: %v", dst.Len(), count, err)
		}
		last, err := readFrameEventPosting(bytes.NewReader(dst.Bytes()), &frame, count-1)
		want := postings[count-1]
		want.Ordinal += frame.FirstOrdinal
		if err != nil || last != want {
			t.Fatalf("last posting = %+v, %v, want %+v", last, err, want)
		}
		err = writeFrameEventPostings(eventSpoolWriterFunc(func(data []byte) (int, error) {
			return len(data) - 1, nil
		}), &frame, postings)
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("short write returned %v", err)
		}
	}
}

type eventSpoolWriterFunc func([]byte) (int, error)

func (f eventSpoolWriterFunc) Write(data []byte) (int, error) { return f(data) }
