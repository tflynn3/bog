package wal

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	"testing/synctest"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

type beforeSyncFile struct {
	file
	check func() error
}

func TestIntakeActivityKeepsBulkDuringSlowCommit(t *testing.T) {
	now := time.Now()
	l := &Log{committing: 8, bulkCommit: true, lastBulk: now.Add(-time.Second), appendPeak: 8}
	if pending, bulk := l.intakeActivityLocked(now); !pending || !bulk {
		t.Fatalf("slow bulk commit: pending=%v, bulk=%v", pending, bulk)
	}
	l.bulkCommit = false
	if pending, bulk := l.intakeActivityLocked(now); !pending || bulk {
		t.Fatalf("paced commit after bulk traffic: pending=%v, bulk=%v", pending, bulk)
	}
	l.committing, l.lastBulk = 0, now.Add(-refillWindow)
	if pending, bulk := l.intakeActivityLocked(now); pending || !bulk {
		t.Fatalf("bulk refill gap: pending=%v, bulk=%v", pending, bulk)
	}
}

func (f beforeSyncFile) Sync() error { return errors.Join(f.check(), f.file.Sync()) }

func TestGroupWritesSelectorBeforeSync(t *testing.T) {
	t.Run("concurrent syncs", func(t *testing.T) { testGroupWritesSelectorBeforeSync(t, false) })
	t.Run("serial syncs during raw reads", func(t *testing.T) { testGroupWritesSelectorBeforeSync(t, true) })
}

func testGroupWritesSelectorBeforeSync(t *testing.T, serial bool) {
	t.Helper()
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	batch, err := store.DecodeValidatedBatch([]byte(`{"ts":"2026-01-02T00:00:00Z","line":"in group"}`))
	if err != nil {
		t.Fatal(err)
	}
	if serial {
		l.PreferSerialCommitsDuringRawReads()
		l.ObserveRawQuery()
	}
	previousEnd := l.offset
	previous := commitMarker(l.offset)
	next := commitMarker(l.offset + frameHeader + int64(len(batch.Payload())))
	syncs := 0
	// Preserve the original descriptor for close, including explicit unlock.
	f := l.f
	defer func() { l.f = f }()
	l.f = beforeSyncFile{f, func() error {
		syncs++
		view, intake, err := l.CaptureForCheckpoint(t.Context())
		if err != nil {
			return err
		}
		end, rows := view.CommittedEnd(), view.NextOrdinal()
		if err := view.Release(); err != nil {
			return err
		}
		if end != previousEnd || rows != 0 {
			return fmt.Errorf("capture during WAL sync saw end %d and %d rows, want %d and 0", end, rows, previousEnd)
		}
		if !intake.Pending || intake.LastCommit.State == CommitDurable {
			return fmt.Errorf("checkpoint intake during WAL sync: %+v", intake)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		staged := 0
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), markerStagePrefix) {
				data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
				if err != nil {
					return err
				}
				if !bytes.Equal(data, next[:]) {
					return errors.New("staged selector is incomplete during WAL sync")
				}
				staged++
			}
		}
		current, err := os.ReadFile(filepath.Join(dir, markerName))
		if err != nil {
			return err
		}
		if staged != 1 || !bytes.Equal(current, previous[:]) {
			return fmt.Errorf("staged selectors = %d, current = %x during WAL sync", staged, current)
		}
		return nil
	}}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	selected, err := os.ReadFile(filepath.Join(dir, markerName))
	if err != nil || !bytes.Equal(selected, next[:]) || syncs != 1 {
		t.Fatalf("selected=%x, error=%v, WAL syncs=%d", selected, err, syncs)
	}
}

func TestDeferredGroupPublishesIndexesAfterSelectorSync(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	if err := l.EnableEventSearch(t.Context()); err != nil {
		t.Fatal(err)
	}
	const row = `{"ts":"2026-01-02T00:00:00Z","line":"Jan 2 00:00:00 host sshd[42]: Accepted password for ana from 192.0.2.10 port 4242 ssh2"}` + "\n"
	const rowsPerBatch = 600
	batch, err := store.DecodeValidatedBatch(bytes.Repeat([]byte(row), rowsPerBatch))
	if err != nil {
		t.Fatal(err)
	}
	group := make([]*appendRequest, 2)
	for i := range group {
		// A deferred preparation can have been admitted under a different
		// index configuration. Build using the active tail at commit.
		prepared, err := prepareValidatedFrames(batch, prepareOptions{contended: true})
		if err != nil {
			t.Fatal(err)
		}
		group[i] = &appendRequest{preparedBatch: prepared, needsIndexes: true, done: make(chan error, 1)}
	}
	// The first request prepared ahead using the active mapping. Delay its
	// result until the data sync starts. The other request needs the
	// fenced fallback because it entered before event search was enabled.
	first := group[0]
	l.mu.Lock()
	first.options = l.prepareOptions()
	l.mu.Unlock()
	first.needsIndexes = false
	indexes := make(chan indexPreparation, 1)
	first.preparingIndexes = indexes
	indexed := first.preparedBatch
	syncing := make(chan struct{})
	notifySync := sync.OnceFunc(func() { close(syncing) })
	l.f = beforeSyncFile{l.f, func() error {
		notifySync()
		return nil
	}}
	sendIndexes := sync.OnceFunc(func() {
		b, err := prepareBatchIndexes(indexed)
		indexes <- indexPreparation{b, err}
	})
	defer sendIndexes()
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	syncDir := l.syncDir
	l.syncDir = func() error {
		close(entered)
		<-release
		return syncDir()
	}
	l.mu.Lock()
	l.initCond()
	l.queue, l.running = group, true
	l.mu.Unlock()
	go l.run()
	waitCaptureTest(t, syncing)
	if before := mustCapture(t, l); before.NextOrdinal() != 0 {
		t.Fatal("capture saw synced data before private indexes completed")
	}
	sendIndexes()
	waitCaptureTest(t, entered)
	before := mustCapture(t, l)
	if n, _ := before.EventScanStats(); before.NextOrdinal() != 0 || n != 0 {
		t.Fatal("capture saw a group before the selector sync")
	}
	for _, req := range group {
		select {
		case err := <-req.done:
			t.Fatalf("append completed before selector sync: %v", err)
		default:
		}
	}
	resume()
	for _, req := range group {
		if err := waitCaptureTest(t, req.done); err != nil {
			t.Fatal(err)
		}
	}
	after := mustCapture(t, l)
	start := batch.Bounds().MinTime
	end := start.Add(time.Second)
	filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: ingest.Success}}
	key := filter.TailIndexKey()
	var seen uint64
	err = after.EventCandidateRuns(t.Context(), start, end, key, nil, func(run ingest.EventRun) error {
		cursor, err := run.Candidates(t.Context(), key, start, end, nil)
		if err != nil {
			return err
		}
		for {
			p, ok, err := cursor.Next()
			if err != nil || !ok {
				return err
			}
			if p.Ordinal != seen {
				t.Errorf("posting ordinal = %d, want %d", p.Ordinal, seen)
			}
			seen++
		}
	})
	if err != nil || seen != 2*rowsPerBatch || after.NextOrdinal() != seen || before.NextOrdinal() != 0 {
		t.Fatalf("after selection: %d postings, %d rows, err %v", seen, after.NextOrdinal(), err)
	}
}

func TestGroupDigestUsesSelectedSuffix(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint between preparation and selection=%t", replace), func(t *testing.T) {
			l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
			selectAtHead := func(sequence uint64, predecessor, generation string) {
				t.Helper()
				a := emptySuccessor(mustCapture(t, l))
				a.Sequence, a.Generation = sequence, generation
				p, err := l.PrepareReplacement(t.Context(), a, predecessor)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := p.Close(); err != nil {
						t.Error(err)
					}
				}()
				r := l.BeginReplacement()
				defer r.Close()
				if _, err := r.SelectPrepared(t.Context(), p, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			appendLine := func(line string) {
				t.Helper()
				wire, rows := testBatch(t, line)
				if err := l.Append(wire, rows); err != nil {
					t.Fatal(err)
				}
			}
			appendLine("covered by first checkpoint")
			first := strings.Repeat("a", 64)
			selectAtHead(1, "", first)
			appendLine("survives only the first checkpoint")
			var group []*appendRequest
			defer func() {
				for _, req := range group {
					req.release()
				}
			}()
			for _, line := range []string{"hashed during coalescing", "joined just before dispatch"} {
				wire, rows := testBatch(t, line)
				group = append(group, prepareTestRequest(t, l, wire, rows))
			}
			sum, err := l.suffix.Clone()
			if err != nil {
				t.Fatal(err)
			}
			digest := groupDigest{base: l.suffix, sum: sum}
			digest.write(group[:1])
			if replace {
				selectAtHead(2, first, strings.Repeat("b", 64))
			}
			if op, err := l.appendGroup(group, digest, groupWrite{}); err != nil {
				t.Fatalf("%s: %v", op, err)
			}
			a, err := l.ReadAuthority()
			if err != nil {
				t.Fatal(err)
			}
			pinned := mustCapture(t, l)
			content, err := io.ReadAll(io.NewSectionReader(pinned, a.CoveredOffset, a.CommittedEnd-a.CoveredOffset))
			if err != nil {
				t.Fatal(err)
			}
			if a.CommittedOrdinal != 4 || a.SuffixSHA256 != fmt.Sprintf("%x", sha256.Sum256(content)) {
				t.Fatalf("selector does not match the new suffix: %+v", a)
			}
		})
	}
}

func TestBulkGroupByteLimitPublishesWholeFrames(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	payload, _ := testBatch(t, strings.Repeat("x", maxGroupBytes/(maxGroup/2)-(8<<10)))
	batch, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	group := make([]*appendRequest, maxGroup)
	for i := range group {
		prepared, err := prepareValidatedFrames(batch, prepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		group[i] = &appendRequest{preparedBatch: prepared, done: make(chan error, 1)}
	}
	var boundaries []uint64
	syncDir := l.syncDir
	l.syncDir = func() error {
		before, err := l.Capture(t.Context())
		if err != nil {
			return err
		}
		boundaries = append(boundaries, before.NextOrdinal())
		return errors.Join(before.Release(), syncDir())
	}
	l.mu.Lock()
	l.initCond()
	l.queue, l.running, l.appendPeak = group, true, maxGroup
	l.mu.Unlock()
	l.run()
	for i, req := range group {
		if err := <-req.done; err != nil {
			t.Fatalf("batch %d failed: %v", i, err)
		}
	}
	if want := []uint64{0, maxGroup / 2}; !slices.Equal(boundaries, want) {
		t.Fatalf("committed boundaries before sync = %v, want %v", boundaries, want)
	}
	if current := mustCapture(t, l); current.NextOrdinal() != maxGroup || current.FrameCount() != maxGroup {
		t.Fatal("bulk groups did not publish every frame")
	}
}

func TestBulkGroupUsesWireAndDecodedLimits(t *testing.T) {
	for _, tc := range []struct {
		name       string
		wire, live int
		want       int
	}{
		{"ordinary buffered writers", 148 << 10, 192 << 10, maxGroup},
		{"large wire frames", maxGroupBytes / 4, 0, 4},
		{"dense decoded frames", 2 << 20, maxLiveQueueBytes / 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &appendRequest{preparedBatch: preparedBatch{
				frame: Frame{End: int64(tc.wire)}, liveBytes: tc.live,
			}}
			queue := make([]*appendRequest, maxGroup+1)
			for i := range queue {
				queue[i] = req
			}
			if got := appendGroupCount(queue); got != tc.want {
				t.Fatalf("group size = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestCommitGroupPreservesFittingPrefix(t *testing.T) {
	queue := make([]*appendRequest, 4)
	for i, size := range []int64{128 << 10, 128 << 10, 256 << 10, 32 << 10} {
		queue[i] = &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: size}}}
	}
	for _, tc := range []struct {
		name   string
		bytes  int64
		frames int
		want   int
	}{
		{"whole group", 600 << 10, 4, 4},
		{"physical byte limit", 256 << 10, 4, 2},
		{"frame limit", 600 << 10, 3, 3},
		{"consecutive oversized heads", 64 << 10, 4, 3},
		{"full frame ledger", 600 << 10, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, base := range []int64{0, 1 << 20} {
				l := &Log{authority: Authority{TailBase: base},
					offset: MaxTailBytes + max(0, int64(len(magic))-base) - tc.bytes,
					frames: make([]Frame, MaxLiveFrames-tc.frames)}
				if got := l.commitGroupCount(queue); got != tc.want {
					t.Fatalf("tail base %d: dispatch %d frames, want %d", base, got, tc.want)
				}
			}
		})
	}
}

func TestCoalescingCollectsPeersWithoutIOFence(t *testing.T) {
	for _, tc := range []struct {
		name string
		wake func(*Log)
		wait time.Duration
	}{
		{"peers ready", func(l *Log) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.queue = append(l.queue, &appendRequest{}, &appendRequest{})
			l.wakeGroup()
		}, 0},
		{"refilling writers join a ready group", func(l *Log) {
			l.mu.Lock()
			l.appendPeak = 8
			l.queue = append(l.queue, &appendRequest{}, &appendRequest{}, &appendRequest{})
			l.wakeGroup()
			l.mu.Unlock()
			time.Sleep(groupWindow / 2)
			l.mu.Lock()
			l.queue = append(l.queue, &appendRequest{}, &appendRequest{}, &appendRequest{}, &appendRequest{})
			l.wakeGroup()
			l.mu.Unlock()
		}, groupWindow / 2},
		{"fenced", func(l *Log) { l.Fence(syscall.EIO) }, 0},
		{"closed", func(l *Log) {
			if err := l.Close(); err != nil {
				t.Error(err)
			}
		}, 0},
		{"deadline survives partial progress", func(l *Log) {
			time.Sleep(groupWindow / 2)
			l.mu.Lock()
			l.queue = append(l.queue, &appendRequest{})
			l.wakeGroup()
			l.mu.Unlock()
		}, groupWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &Log{queue: []*appendRequest{{}}, appendPeak: 3}
				elapsed := make(chan time.Duration, 1)
				go func() {
					var timer *time.Timer
					start := time.Now()
					l.mu.Lock()
					l.coalesce(&timer, nil)
					l.mu.Unlock()
					elapsed <- time.Since(start)
				}()
				synctest.Wait()
				select {
				case <-elapsed:
					t.Fatal("dispatched before peers or the deadline")
				default:
				}
				if !l.ioMu.TryLock() {
					t.Fatal("coalescing held the I/O fence")
				}
				l.ioMu.Unlock()
				tc.wake(l)
				if got := <-elapsed; got != tc.wait {
					t.Fatalf("waited %v, want %v", got, tc.wait)
				}
			})
		})
	}
}

func TestLargeBatchGroupWaitIsBounded(t *testing.T) {
	for _, tc := range []struct {
		name      string
		preparing int
		wait      time.Duration
		peak      int
	}{
		{"idle peers", 0, refillGrace, 7},
		{"active peers", 7, refillWindow, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 64 << 10}}}
				l := &Log{queue: []*appendRequest{req}, appendPeak: 8, preparing: tc.preparing}
				l.mu.Lock()
				var timer *time.Timer
				start := time.Now()
				l.coalesce(&timer, nil)
				l.mu.Unlock()
				if got := time.Since(start); got != tc.wait {
					t.Fatalf("waited %v, want %v", got, tc.wait)
				}
				if l.appendPeak != tc.peak {
					t.Fatalf("observed writers = %d, want %d", l.appendPeak, tc.peak)
				}
			})
		})
	}
}

func TestBulkGroupDispatchesWithoutWaitingForSlowPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
		l := &Log{queue: make([]*appendRequest, 3*maxGroup/4), preparing: maxGroup / 4, appendPeak: maxGroup}
		for i := range l.queue {
			l.queue[i] = req
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		var timer *time.Timer
		start := time.Now()
		l.coalesce(&timer, nil)
		if elapsed := time.Since(start); elapsed != refillGrace {
			t.Fatalf("dispatch took %v with %d ready batches, want %v", elapsed, len(l.queue), refillGrace)
		}
		if l.appendPeak != maxGroup {
			t.Fatalf("slow peers changed the refill estimate to %d", l.appendPeak)
		}
	})
}

func TestBulkGroupGivesProgressOneMoreGrace(t *testing.T) {
	for _, reachesTarget := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
			l := &Log{queue: make([]*appendRequest, 20), preparing: 12, appendPeak: maxGroup}
			for i := range l.queue {
				l.queue[i] = req
			}
			add := func(n int) {
				l.mu.Lock()
				for range n {
					l.queue = append(l.queue, req)
				}
				l.preparing -= n
				l.wakeGroup()
				l.mu.Unlock()
			}
			elapsed := make(chan time.Duration, 1)
			go func() {
				var timer *time.Timer
				l.mu.Lock()
				start := time.Now()
				l.coalesce(&timer, nil)
				l.mu.Unlock()
				elapsed <- time.Since(start)
			}()
			synctest.Wait()
			time.Sleep(refillGrace / 2)
			add(4)
			time.Sleep(refillGrace)
			select {
			case at := <-elapsed:
				t.Fatalf("advancing refill dispatched after %v", at)
			default:
			}
			want := 2 * refillGrace
			if reachesTarget {
				add(4)
				want = 3 * refillGrace / 2
			}
			if got := <-elapsed; got != want {
				t.Fatalf("dispatch after %v with %d ready, want %v", got, len(l.queue), want)
			}
		})
	}
}

func TestLargeBatchRefillKeepsWritersTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
		l := &Log{queue: []*appendRequest{req, req, req}, appendPeak: 8, preparing: 5}
		elapsed := make(chan time.Duration, 1)
		go func() {
			var timer *time.Timer
			l.mu.Lock()
			start := time.Now()
			l.coalesce(&timer, nil)
			l.mu.Unlock()
			elapsed <- time.Since(start)
		}()
		synctest.Wait()
		const gap = 750 * time.Microsecond
		for range 5 {
			time.Sleep(gap)
			l.mu.Lock()
			l.preparing--
			l.queue = append(l.queue, req)
			l.wakeGroup()
			l.mu.Unlock()
			synctest.Wait()
		}
		if got := <-elapsed; got != 5*gap {
			t.Fatalf("group dispatched after %v, want %v", got, 5*gap)
		}
	})
}

func TestUnderfilledGroupWaitsForAdmittedHTTPPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
		l := &Log{queue: []*appendRequest{req, req, req}, appendPeak: 8}
		elapsed := make(chan time.Duration, 1)
		go func() {
			var timer *time.Timer
			l.mu.Lock()
			start := time.Now()
			l.coalesce(&timer, nil)
			l.mu.Unlock()
			elapsed <- time.Since(start)
		}()
		synctest.Wait()
		// Only one of the missing peers has more data. Its validation
		// can outlast the idle grace without waiting for the other four.
		time.Sleep(refillGrace / 2)
		preparation := l.TrackIngestPreparation()
		synctest.Wait()
		const refillTime = 4 * time.Millisecond
		time.Sleep(refillTime - refillGrace/2)
		l.mu.Lock()
		l.queue = append(l.queue, req)
		l.mu.Unlock()
		preparation.Close()
		preparation.Close()
		if got := <-elapsed; got != refillTime {
			t.Fatalf("group dispatched after %v, want %v", got, refillTime)
		}
		if l.receiving != 0 || l.appendPeak != 7 {
			t.Fatalf("HTTP requests preparing = %d, concurrency estimate = %d", l.receiving, l.appendPeak)
		}
	})
}

func TestPartialRefillCanCollectLateReadyPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
		l := &Log{queue: []*appendRequest{req}, appendPeak: 4}
		elapsed := make(chan time.Duration, 1)
		go func() {
			var timer *time.Timer
			l.mu.Lock()
			start := time.Now()
			l.coalesce(&timer, nil)
			l.mu.Unlock()
			elapsed <- time.Since(start)
		}()
		synctest.Wait()
		const gap = 3 * refillGrace / 4
		for _, peers := range [][]*appendRequest{{req, req}, {req}} {
			time.Sleep(gap)
			l.mu.Lock()
			l.queue = append(l.queue, peers...)
			l.wakeGroup()
			l.mu.Unlock()
		}
		if got := <-elapsed; got != 2*gap {
			t.Fatalf("group dispatched after %v, want %v", got, 2*gap)
		}
	})
}

func TestCoalescingReturnsToSingleWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
		l := &Log{queue: []*appendRequest{req}, appendPeak: 8}
		l.mu.Lock()
		defer l.mu.Unlock()
		var timer *time.Timer
		for peak := 7; peak >= 1; peak-- {
			l.coalesce(&timer, nil)
			if l.appendPeak != peak {
				t.Fatalf("concurrency estimate = %d, want %d", l.appendPeak, peak)
			}
		}
		start := time.Now()
		l.coalesce(&timer, nil)
		if time.Since(start) != 0 {
			t.Fatal("lone writer waited for departed peers")
		}
	})
}

func TestAppendRetainsPacedCohortAcrossShortIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &Log{lastGroup: time.Now(), appendPeak: 32}
		time.Sleep(100 * time.Millisecond)
		if _, err := l.beginPreparation(nil, 32<<10); err != nil {
			t.Fatal(err)
		}
		l.mu.Lock()
		peak := l.appendPeak
		l.preparing--
		l.mu.Unlock()
		if peak != 32 {
			t.Fatalf("paced wave lost its cohort of 32, got %d", peak)
		}
		time.Sleep(writerIdle)
		if _, err := l.beginPreparation(nil, 32<<10); err != nil {
			t.Fatal(err)
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.appendPeak != 1 {
			t.Fatalf("isolated append kept a stale cohort of %d", l.appendPeak)
		}
	})
}

func TestIngestPreparationTransfersWhenWALHasRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &Log{queue: make([]*appendRequest, maxGroup)}
		preparation := l.TrackIngestPreparation()
		defer preparation.Close()
		done := make(chan error, 1)
		go func() {
			_, err := l.beginPreparation(preparation, 0)
			done <- err
		}()
		synctest.Wait()
		l.mu.Lock()
		if l.receiving != 1 || l.preparing != 0 {
			t.Errorf("while awaiting capacity: receiving=%d preparing=%d", l.receiving, l.preparing)
		}
		l.queue = l.queue[:maxGroup-1]
		l.cond.Broadcast()
		l.mu.Unlock()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if l.receiving != 0 || l.preparing != 1 || l.admittedAppends() != maxGroup {
			t.Fatalf("after handoff: receiving=%d preparing=%d admitted=%d", l.receiving, l.preparing, l.admittedAppends())
		}
		if err := l.finishPreparation(preparedBatch{}, syscall.EIO); !errors.Is(err, syscall.EIO) {
			t.Fatalf("finish preparation = %v", err)
		}
		preparation.Close()
		if l.receiving != 0 || l.preparing != 0 {
			t.Fatalf("after rejection: receiving=%d preparing=%d", l.receiving, l.preparing)
		}
	})
}

func TestIngestPreparationCancellationWhileQueueIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &Log{queue: make([]*appendRequest, maxGroup)}
		p := l.TrackIngestPreparation()
		defer p.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- p.AppendValidatedContext(ctx, store.ValidatedBatch{}) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("append returned before cancellation: %v", err)
		default:
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("append returned %v, want cancellation", err)
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.receiving != 0 || l.preparing != 0 || len(l.queue) != maxGroup {
			t.Fatalf("cancelled admission changed the queue: receiving=%d preparing=%d queued=%d", l.receiving, l.preparing, len(l.queue))
		}
	})
}

func TestLargeBatchRefillStopsAtAbsoluteDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := &appendRequest{preparedBatch: preparedBatch{frame: Frame{End: 128 << 10}}}
		l := &Log{queue: []*appendRequest{req}, appendPeak: maxGroup}
		preparation := l.TrackIngestPreparation()
		defer preparation.Close()
		elapsed := make(chan time.Duration, 1)
		go func() {
			var timer *time.Timer
			l.mu.Lock()
			start := time.Now()
			l.coalesce(&timer, nil)
			l.mu.Unlock()
			elapsed <- time.Since(start)
		}()
		synctest.Wait()
		const gap = 700 * time.Microsecond
		for range refillWindow / gap {
			time.Sleep(gap)
			l.mu.Lock()
			l.queue = append(l.queue, req)
			l.wakeGroup()
			l.mu.Unlock()
			synctest.Wait()
		}
		if got := <-elapsed; got != refillWindow {
			t.Fatalf("group dispatched after %v, want %v", got, refillWindow)
		}
	})
}

func TestValidatedGroupFailureRetryAndReplay(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	inputs := []string{
		`{"ts":"2026-01-02T00:00:00Z","line":"seed"}`,
		"\n" + `{"line":"first\trow","ts":"2026-01-02T01:00:00.000000001+01:00"}`,
		`{"ts":"2026-01-02T00:00:00.000000001Z","line":"second row"}`,
	}
	var batches []store.ValidatedBatch
	var want []store.Row
	for _, input := range inputs {
		batch, err := store.DecodeValidatedBatch([]byte(input))
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, batch)
		want = append(want, batch.Rows()...)
	}
	if err := l.AppendValidated(batches[0]); err != nil {
		t.Fatal(err)
	}
	runGroup := func(t *testing.T, wantErr error) {
		t.Helper()
		l.mu.Lock()
		group := make([]*appendRequest, 0, 3)
		for _, b := range []store.ValidatedBatch{batches[1], batches[1], batches[2]} {
			prepared, err := l.prepareValidatedBatch(b, l.prepareOptions())
			if err != nil {
				l.mu.Unlock()
				t.Fatal(err)
			}
			group = append(group, &appendRequest{preparedBatch: prepared, done: make(chan error, 1)})
		}
		l.queue, l.running = group, true
		l.mu.Unlock()
		l.run()
		for _, req := range group {
			if err := <-req.done; !errors.Is(err, wantErr) || errors.Is(err, ErrUncertain) {
				t.Fatalf("group append = %v, want %v", err, wantErr)
			}
		}
	}
	old := mustCapture(t, l)
	for _, tc := range []struct {
		name string
		fail func()
		err  error
	}{
		{"commit record creation", func() { l.dir = l.f.(*os.File) }, syscall.ENOTDIR},
		{"WAL sync", func() { l.f = &eventSyncFailure{file: l.f} }, syscall.ENOSPC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalFile, originalDir := l.f, l.dir
			defer func() { l.f, l.dir = originalFile, originalDir }()
			tc.fail()
			runGroup(t, tc.err)
			afterFailure := mustCapture(t, l)
			if afterFailure.NextOrdinal() != 1 || afterFailure.CommittedEnd() != old.CommittedEnd() {
				t.Fatal("failed group changed the committed boundary")
			}
		})
	}
	runGroup(t, nil)
	if current := mustCapture(t, l); current.NextOrdinal() != 4 || old.NextOrdinal() != 1 {
		t.Fatal("retry did not publish the whole group or changed the prior capture")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	var recovered store.Store
	reopened, err := Open(dir, &recovered)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	}()
	start := want[0].TS
	want = slices.Insert(want, 2, want[1])
	if got := recovered.Query(start, start.Add(time.Second), "", 10); !slices.Equal(got, want) {
		t.Fatalf("replayed %+v, want %+v", got, want)
	}
}
