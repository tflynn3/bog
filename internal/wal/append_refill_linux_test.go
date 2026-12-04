package wal

import (
	"bytes"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

type pausedRefillFile struct {
	file
	beforeWrite func()
}

func TestWideRefillGivesAdmittedPeersOneLastTurn(t *testing.T) {
	for _, complete := range []bool{true, false} {
		name := "stalled peers"
		if complete {
			name = "peers join"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const cohort, threshold = 32, 24
				var group [cohort]*appendRequest
				for i := range group {
					group[i] = &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
				}
				l := &Log{queue: group[:20], receiving: 12, appendPeak: cohort}
				dispatched := make(chan int, 1)
				started := time.Now()
				go func() {
					l.mu.Lock()
					defer l.mu.Unlock()
					var timer *time.Timer
					l.coalesce(&timer, &groupWrite{})
					dispatched <- len(l.queue)
				}()
				time.Sleep(refillGrace + time.Nanosecond)
				l.mu.Lock()
				l.queue, l.receiving = group[:threshold], cohort-threshold
				l.wakeGroup()
				l.mu.Unlock()
				synctest.Wait()
				select {
				case got := <-dispatched:
					t.Fatalf("dispatched %d frames immediately at the partial threshold", got)
				default:
				}
				want := threshold
				if complete {
					time.Sleep(refillGrace / 2)
					l.mu.Lock()
					l.queue, l.receiving = group[:], 0
					l.wakeGroup()
					l.mu.Unlock()
					want = cohort
				}
				if got := <-dispatched; got != want {
					t.Fatalf("dispatched %d frames, want %d", got, want)
				}
				if elapsed := time.Since(started); elapsed > 2*refillGrace+time.Nanosecond {
					t.Fatalf("refill occupied %v after reaching the partial threshold", elapsed)
				}
			})
		})
	}
}

func (f pausedRefillFile) Write(data []byte) (int, error) {
	f.beforeWrite()
	return f.file.Write(data)
}

func TestMediumRefillStartsPrefixDuringInitialGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const cohort, prefixSize = 8, 6
		l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
		group := makeBulkGroup(t, l, cohort)
		for _, req := range group {
			defer req.release()
		}
		l.queue, l.preparing, l.appendPeak = group[:cohort/2], cohort/2, cohort
		prefix := make(chan groupWrite, 1)
		go func() {
			var write groupWrite
			var timer *time.Timer
			l.mu.Lock()
			l.coalesce(&timer, &write)
			l.mu.Unlock()
			if write.fenced {
				write.joinRefill()
				l.ioMu.Unlock()
				write.fence.End()
			}
			prefix <- write
		}()
		synctest.Wait()
		if !l.ioMu.TryLock() {
			t.Fatal("the medium group started writeback with only half its frames")
		}
		l.ioMu.Unlock()
		l.mu.Lock()
		l.queue, l.preparing = group[:prefixSize], cohort-prefixSize
		l.wakeGroup()
		l.mu.Unlock()
		synctest.Wait()
		if l.ioMu.TryLock() {
			l.ioMu.Unlock()
			t.Error("the medium group did not start a prefix write during its initial grace")
		}
		time.Sleep(refillGrace / 2)
		l.mu.Lock()
		l.queue, l.preparing = group, 0
		l.wakeGroup()
		l.mu.Unlock()
		written := <-prefix
		if written.err != nil || written.count != prefixSize {
			t.Fatalf("prefix wrote %d frames, want %d: %v", written.count, prefixSize, written.err)
		}
	})
}

func TestRefillDispatchesWhilePrefixWrites(t *testing.T) {
	for _, cohort := range []struct {
		name             string
		size, prefixSize int
	}{
		{name: "eight writers", size: 8, prefixSize: 6},
		{name: "32 writers", size: 32, prefixSize: 16},
	} {
		t.Run(cohort.name, func(t *testing.T) {
			t.Run("commit", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { testRefillDispatchesWhilePrefixWrites(t, cohort.size, cohort.prefixSize, false) })
			})
			t.Run("rollback", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { testRefillDispatchesWhilePrefixWrites(t, cohort.size, cohort.prefixSize, true) })
			})
		})
	}
}

func testRefillDispatchesWhilePrefixWrites(t *testing.T, size, prefixSize int, failWrite bool) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	group := makeBulkGroup(t, l, size)
	for _, req := range group {
		defer req.release()
	}
	started, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	f := l.f
	var underlying file = f
	if failWrite {
		underlying = &groupFile{File: f.(*os.File), failWrite: 3}
	}
	l.f = pausedRefillFile{underlying, sync.OnceFunc(func() {
		close(started)
		<-release
	})}
	defer func() { l.f = f }()
	var writer sync.WaitGroup
	defer writer.Wait()
	defer resume()

	l.queue, l.appendPeak, l.preparing = group[:prefixSize:prefixSize], size, size-prefixSize
	dispatched := make(chan struct{})
	done := make(chan error, 1)
	writer.Go(func() {
		var timer *time.Timer
		var write groupWrite
		l.mu.Lock()
		digest := l.coalesce(&timer, &write)
		ready := l.queue
		l.mu.Unlock()
		if write.fenced {
			defer write.fence.End()
			defer l.ioMu.Unlock()
		}
		close(dispatched)
		if write.refill == nil || len(ready) != len(group) {
			if write.refill != nil {
				<-write.refill
			}
			done <- errors.New("refill did not dispatch all frames with a pending prefix")
			return
		}
		_, err := l.appendGroup(ready, digest, write)
		done <- err
	})
	waitCaptureTest(t, started)
	l.mu.Lock()
	l.queue, l.preparing = group, 0
	l.wakeGroup()
	l.mu.Unlock()
	waitCaptureTest(t, dispatched)
	synctest.Wait()
	staged, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, entry := range staged {
		found = found || strings.HasPrefix(entry.Name(), markerStagePrefix)
	}
	if !found {
		t.Fatal("selector did not stage while the prefix write was blocked")
	}
	if captured := mustCapture(t, l); captured.NextOrdinal() != 0 {
		t.Fatal("capture advanced while the prefix write was blocked")
	}
	select {
	case err := <-done:
		t.Fatalf("commit finished with a prefix still pending: %v", err)
	default:
	}
	resume()
	err = waitCaptureTest(t, done)
	if failWrite {
		if err == nil || errors.Is(err, ErrUncertain) {
			t.Fatalf("expected a confirmed rollback, got %v", err)
		}
		if captured := mustCapture(t, l); captured.NextOrdinal() != 0 || captured.FrameCount() != 0 {
			t.Fatal("rollback published part of the group")
		}
		staged, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range staged {
			if strings.HasPrefix(entry.Name(), markerStagePrefix) {
				t.Fatal("rollback leaked a staged selector")
			}
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if captured := mustCapture(t, l); captured.NextOrdinal() != uint64(size*1000) || captured.FrameCount() != size {
		t.Fatalf("commit did not publish all %d complete frames", size)
	}
}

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
		failSecondChunk    bool
	}{
		{name: "select whole group"},
		{name: "roll back a sync failure", failureStage: "wal_sync"},
		{name: "roll back a partial prefix", failureStage: "wal_write"},
		{name: "roll back a partial extension", failureStage: "wal_write", failSecondChunk: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			appendSearchLine(t, l, "seed")
			before := mustCapture(t, l)
			group := makeBulkGroup(t, l, 12)
			defer func() {
				for _, req := range group {
					req.release()
				}
			}()
			commit := func() {
				l.mu.Lock()
				var write groupWrite
				prefix := l.prepareRefillWrite(&write, group[:4])
				l.mu.Unlock()
				if !write.fenced {
					t.Fatal("bulk prefix did not get the writer fence")
				}
				defer l.ioMu.Unlock()
				if test.failureStage == "wal_write" && !test.failSecondChunk {
					f := l.f.(*os.File)
					l.f = &groupFile{File: f, failWrite: 3}
					defer func() { l.f = f }()
					write.writePrefix(l, prefix)
					if write.err == nil || write.count != 0 {
						t.Fatalf("partially written prefix = %d frames, %v", write.count, write.err)
					}
					stage, err := l.appendGroup(group, groupDigest{}, write)
					if stage != test.failureStage || err != write.err {
						t.Fatalf("append after a partial write = %s, %v", stage, err)
					}
					return
				}
				write.writePrefix(l, prefix)
				if write.err != nil || write.count != 4 {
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
				if test.failSecondChunk {
					f := l.f.(*os.File)
					l.f = &groupFile{File: f, failWrite: 3}
					defer func() { l.f = f }()
				}
				if test.failSecondChunk {
					stage, err := l.appendGroup(group, groupDigest{}, write)
					if stage != test.failureStage || err == nil || errors.Is(err, ErrUncertain) {
						t.Fatalf("append after a partial extension = %s, %v", stage, err)
					}
					return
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
			want := uint64(12001)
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

func TestAppendSelectorReusesDetachedInodeAcrossRecordSizes(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	// Make the private predecessor longer than the next record. This also
	// exercises a replacement generation or ordinary-to-retained transition.
	const target = "selector.test"
	previous := []byte("an independently selected predecessor record")
	if err := l.root.WriteFile(target, previous, 0600); err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{
		[]byte("first successor"), []byte("short"), bytes.Repeat([]byte("longer"), 120), []byte("final"),
	} {
		name, f, dataOnly, err := l.prepareAppendSelector(data, !l.appendSelector.unsupported)
		if err != nil {
			t.Fatal(err)
		}
		record := l.syncGroupRecord(groupRecord{name: name, target: target, reuse: !l.appendSelector.unsupported, dataOnly: dataOnly}, f)
		if record.err != nil {
			t.Fatal(record.err)
		}
		if now, err := l.root.ReadFile(target); err != nil || !bytes.Equal(now, previous) {
			t.Fatalf("staging changed selected record to %q: %v", now, err)
		}
		if stage, err := l.selectGroupRecord(record); err != nil {
			t.Fatalf("select at %s: %v", stage, err)
		}
		if now, err := l.root.ReadFile(target); err != nil || !bytes.Equal(now, data) {
			t.Fatalf("selected record = %q, want %q: %v", now, data, err)
		}
		previous = data
	}
}

func TestBulkAppendRecoversSelectedSuffixAfterSelectorReuse(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	appendSearchLine(t, l, "covered")
	before := mustCapture(t, l)
	cutoff := before.CommittedEnd()
	a := Authority{Generation: strings.Repeat("a", 64), CoveredOffset: cutoff, NextOrdinal: 1,
		CommittedEnd: cutoff, CommittedOrdinal: 1}
	if _, err := l.Activate(t.Context(), a, before); err != nil {
		t.Fatal(err)
	}
	selected := mustCapture(t, l)
	for range 2 {
		group := makeBulkGroup(t, l, 8)
		l.ioMu.Lock()
		stage, err := l.appendGroup(group, groupDigest{}, groupWrite{})
		l.ioMu.Unlock()
		for _, req := range group {
			req.release()
		}
		if err != nil {
			t.Fatalf("append at %s: %v", stage, err)
		}
	}
	const want = 16001
	current := mustCapture(t, l)
	if current.NextOrdinal() != want || selected.NextOrdinal() != 1 {
		t.Fatalf("current ordinal %d, held ordinal %d", current.NextOrdinal(), selected.NextOrdinal())
	}
	if !l.appendSelector.unsupported && l.appendSelector.spare == "" {
		t.Fatal("grouped retained appends did not detach a selector")
	}
	closeLog(t, l)
	reopened := openFrameSearchTestLog(t, dir, func(l *Log) error {
		authority, err := l.ReadAuthority()
		if err != nil {
			return err
		}
		return l.OpenSelected(authority, func(*Capture) error { return nil })
	})
	if got := mustCapture(t, reopened).NextOrdinal(); got != want {
		t.Fatalf("recovered %d rows, want ordinal %d", got, want)
	}
}
