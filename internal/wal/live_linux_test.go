package wal

import (
	"bytes"
	"context"
	"encoding/json"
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

func nextLiveRow(ctx context.Context, s *LiveSubscription) (store.Row, error) {
	var row [1]store.Row
	_, err := s.NextBatch(ctx, row[:])
	return row[0], err
}

func expectLiveRows(t *testing.T, s *LiveSubscription, rows []store.Row) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for i, want := range rows {
		got, err := nextLiveRow(ctx, s)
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
	if got := early.StartOrdinal(); got != 1 {
		t.Fatalf("start ordinal after recovery = %d, want 1", got)
	}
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
		prepareTestRequest(t, l, a, ar),
		prepareTestRequest(t, l, b, br),
	}
	l.mu.Lock()
	l.initCond()
	l.queue, l.running = group, true
	l.mu.Unlock()
	go l.run()
	waitCaptureTest(t, entered)
	during := subscribeLive(t, l)
	if got := during.StartOrdinal(); got != early.StartOrdinal() {
		t.Fatalf("unpublished commit changed start ordinal to %d", got)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	if _, err := nextLiveRow(ctx, during); !errors.Is(err, context.DeadlineExceeded) {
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
	if got, want := late.StartOrdinal(), uint64(1+len(want)); got != want {
		t.Fatalf("start ordinal after commit = %d, want %d", got, want)
	}
	l.syncDir = syncDir
	p, rows = testBatch(t, "after registration")
	if err := l.Append(p, rows); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []*LiveSubscription{early, during, late} {
		expectLiveRows(t, sub, rows)
	}
}

func TestLiveReplayOverflowQueuesBehindFixedGap(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	s, err := l.SubscribeLiveWithReplay()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	largePayload, largeRows := testBatch(t, strings.Repeat("a", 3<<20))
	appendRows := func(payload []byte, rows []store.Row) {
		t.Helper()
		if err := l.Append(payload, rows); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 { // Ordinals 0 and 1 are queued. Ordinal 2 overflows.
		appendRows(largePayload, largeRows)
	}
	if !l.LiveReplayPending() {
		t.Fatal("overflow did not mark live replay pending")
	}
	var dst [4]store.Row
	check := func(from, end uint64, want ...store.Row) {
		t.Helper()
		clear(dst[:])
		n, through, err := s.NextReplayBatch(ctx, from, dst[:])
		if err != nil || through != end || !slices.Equal(dst[:n], want) {
			t.Fatalf("from %d: got %d rows, end %d, error %v; want %d rows, end %d", from, n, through, err, len(want), end)
		}
	}
	check(0, 0, largeRows...)
	check(1, 0, largeRows...)

	// A new commit before the consumer takes the gap belongs to its
	// contiguous disk range.
	p, r := testBatch(t, "committed across the gap")
	appendRows(p, r)
	check(2, 4)
	if !l.LiveReplayPending() {
		t.Fatal("pending replay cleared when the gap was assigned")
	}
	for range 2 {
		appendRows(largePayload, largeRows)
	}
	appendRows(p, r)                    // A small batch fits behind the two large ones.
	appendRows(largePayload, largeRows) // The queue overflows again at ordinal 7.
	appendRows(p, r)                    // Do not create small holes inside the second gap.

	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	syncDir := l.syncDir
	l.syncDir = func() error {
		close(entered)
		<-release
		return syncDir()
	}
	done := make(chan error, 1)
	go func() { done <- l.Append(p, r) }()
	waitCaptureTest(t, entered)
	// The producer can drain the next queued prefix immediately after
	// replay. The group at the durability fence does not belong to its
	// next gap.
	check(4, 0, largeRows...)
	check(5, 0, largeRows...)
	check(6, 0, r...)
	check(7, 9)
	resume()
	if err := waitCaptureTest(t, done); err != nil {
		t.Fatal(err)
	}
	l.syncDir = syncDir
	check(9, 0, r...)
	if !l.LiveReplayPending() {
		t.Fatal("pending replay cleared before the producer reached the frontier")
	}

	source, err := s.OpenReplay(ctx, 2, 9)
	pin := source.WAL
	if err != nil || pin == nil {
		t.Fatalf("pin replay WAL: %v", err)
	}
	var scratch LiveReplayScratch
	var replay []store.Row
	for _, from := range []uint64{2, 7} {
		if err := scanLiveTestRows(ctx, &scratch, pin, from, from+2, func(_ uint64, row store.Row) (bool, error) {
			replay = append(replay, row)
			return true, nil
		}); err != nil {
			t.Error(err)
		}
	}
	if err := pin.Release(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(replay, []store.Row{largeRows[0], r[0], largeRows[0], r[0]}) {
		t.Fatal("the capture did not contain both complete replay gaps")
	}

	// An idle read at the frontier remains cancelable. A new commit
	// must then wake the next reader normally.
	waitCtx, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	_, _, err = s.NextReplayBatch(waitCtx, 10, dst[:])
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("caught-up read returned %v, want cancellation", err)
	}
	if l.LiveReplayPending() {
		t.Fatal("caught-up subscriber still reports pending replay")
	}
	appendRows(p, r)
	check(10, 0, r...)
	s.Close()
	if _, _, err := s.NextReplayBatch(ctx, 11, dst[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("closed subscriber: %v", err)
	}
}

func TestBulkLiveReplayBoundsDecodedQueue(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	s, err := l.SubscribeLiveWithReplay()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)

	group := make([]*appendRequest, 4)
	rows := make([]store.Row, len(group))
	for i := range group {
		payload, batch := testBatch(t, strings.Repeat(string(rune('a'+i)), 512<<10))
		group[i] = prepareTestRequest(t, l, payload, batch)
		rows[i] = batch[0]
	}
	l.mu.Lock()
	l.initCond()
	l.queue, l.running = group, true
	l.mu.Unlock()
	go l.run()
	for _, req := range group {
		if err := waitCaptureTest(t, req.done); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var dst [1]store.Row
	for i, row := range rows[:3] {
		n, through, err := s.NextReplayBatch(ctx, uint64(i), dst[:])
		if err != nil || n != 1 || through != 0 || dst[0] != row {
			t.Fatalf("queued row %d: count=%d through=%d error=%v", i, n, through, err)
		}
		clear(dst[:])
	}
	n, through, err := s.NextReplayBatch(ctx, 3, dst[:])
	if err != nil || n != 0 || through != 4 {
		t.Fatalf("bulk replay gap: count=%d through=%d error=%v", n, through, err)
	}
	source, err := s.OpenReplay(ctx, 3, through)
	pin := source.WAL
	if err != nil || pin == nil {
		t.Fatalf("pin bulk replay: %v", err)
	}
	var scratch LiveReplayScratch
	stageErr := scratch.Stage(ctx, pin, 3, through, false)
	if err := errors.Join(stageErr, pin.Release()); err != nil {
		t.Fatal(err)
	}
	var seen bool
	err = scratch.ScanCachedRecords(ctx, 3, through, false, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		seen = ordinal == 3 && record.Row == rows[3]
		return true, nil
	})
	if err != nil || !seen {
		t.Fatalf("replay did not deliver the exact overflow row: %v", err)
	}
}

func TestLiveReplayRecentRowsSeekAcrossEvictionAndUncachedFrames(t *testing.T) {
	var cache recentFrameCache
	first := uint64(3)
	add := func(rows []store.Row, charge int) {
		t.Helper()
		var payload []byte
		for _, row := range rows {
			record, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			payload = append(payload, record...)
			payload = append(payload, '\n')
		}
		records, err := store.DecodeBorrowedValidatedBatch(payload)
		if err != nil {
			t.Fatal(err)
		}
		_, decoded := records.Borrow()
		frame := Frame{FirstOrdinal: first, NextOrdinal: first + uint64(len(rows))}
		cache.publish(&frame, &appendRequest{preparedBatch: preparedBatch{records: records, rows: decoded, liveBytes: charge}})
		first = frame.NextOrdinal
	}
	stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	a := store.Row{TS: stamp, Line: "a"}
	b := store.Row{TS: stamp.Add(-time.Second), Line: "b"}
	for range recentFrameSlots + 1 {
		add([]store.Row{a}, 256)
	}
	hole := first
	add([]store.Row{a}, recentFrameBytes+1)
	add([]store.Row{a, b, b}, 512)
	for _, tc := range []struct {
		name          string
		from, through uint64
		want          []store.Row
	}{
		{name: "before cache", from: 2, through: first},
		{name: "evicted", from: 3, through: first},
		{name: "oldest resident", from: 5, through: first, want: []store.Row{a}},
		{name: "uncached frame", from: hole, through: first},
		{name: "middle of frame", from: hole + 2, through: first, want: []store.Row{b, b}},
		{name: "through within frame", from: hole + 1, through: hole + 2, want: []store.Row{a}},
		{name: "after cache", from: first, through: first + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := cache.replay(tc.from, tc.through)
			if !slices.Equal(rows, tc.want) || cap(rows) != len(rows) {
				t.Fatalf("replay = %v with capacity %d, want %v", rows, cap(rows), tc.want)
			}
		})
	}
}

func TestUnfilteredPrefixPrunesFramesBeyondLookahead(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	start := time.Date(2025, 3, 14, 12, 0, 0, 0, time.UTC)
	tie := start.Add(time.Second)
	appendFrameSearchRows(t, l,
		store.Row{TS: tie, Line: "earlier tie"},
		store.Row{TS: start, Line: "resume anchor"},
		store.Row{TS: tie, Line: "lookahead"})
	appendFrameSearchRows(t, l, store.Row{TS: tie, Line: strings.Repeat("x", 1<<20)})
	appendFrameSearchRows(t, l, store.Row{TS: start, Line: "backdated after anchor"})
	c := mustCapture(t, l)

	// The large frame alone would exceed this budget. Its timestamp ties
	// with the known lookahead, but every ordinal in the frame is later.
	work := store.NewQueryWork(t.Context(), 64)
	var ordinals []uint64
	err := c.ScanUnfilteredPrefix(t.Context(), start, tie.Add(time.Second), &store.TailPosition{Time: start, Ordinal: 1}, work,
		func() (store.TailPosition, bool) { return store.TailPosition{Time: tie, Ordinal: 2}, true },
		func(ordinal uint64, _ store.Row) error {
			ordinals = append(ordinals, ordinal)
			return nil
		})
	slices.Sort(ordinals)
	if err != nil || !slices.Equal(ordinals, []uint64{0, 2, 4}) {
		t.Fatalf("prefix scan visited ordinals %v: %v", ordinals, err)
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
				if _, err := nextLiveRow(ctx, sub); !errors.Is(err, ErrUncertain) {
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
	if _, err := nextLiveRow(ctx, slow); !errors.Is(err, ErrLiveOverflow) {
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
				_, err := nextLiveRow(ctx, sub)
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

func TestLiveBatchDrainAcrossCommits(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l := openLiveTestLog(t, t.TempDir())
	a, b := subscribeLive(t, l), subscribeLive(t, l)
	first, firstRows := testBatch(t, "first")
	empty, emptyRows := testBatch(t, "")
	last, lastRows := testBatch(t, "last")
	lastBatch := append(append(empty, '\n'), last...)
	lastBatchRows := append(emptyRows, lastRows...)
	want := append(slices.Clone(firstRows), lastBatchRows...)
	if err := l.Append(first, firstRows); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(lastBatch, lastBatchRows); err != nil {
		t.Fatal(err)
	}
	clear(firstRows)
	clear(lastBatchRows)
	dst := make([]store.Row, 2)
	for _, s := range []*LiveSubscription{a, b} {
		for _, batch := range [][]store.Row{want[:2], want[2:]} {
			n, err := s.NextBatch(ctx, dst)
			if err != nil || !slices.Equal(dst[:n], batch) {
				t.Fatalf("batch = %+v, %v; want %+v", dst[:n], err, batch)
			}
			clear(dst[:n])
		}
	}
}

func TestLiveBatchChargesBackingUntilNextDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l := openLiveTestLog(t, t.TempDir())
	stalled, draining := subscribeLive(t, l), subscribeLive(t, l)
	p, rows := testBatch(t, strings.Repeat("x", 3<<20))
	for range 2 {
		if err := l.Append(p, rows); err != nil {
			t.Fatal(err)
		}
	}
	dst := make([]store.Row, 3)
	n, err := stalled.NextBatch(ctx, dst)
	if err != nil || n != 1 || dst[0] != rows[0] {
		t.Fatalf("oversize row drain = %d, %v", n, err)
	}
	for range 2 {
		n, err := draining.NextBatch(ctx, dst[1:])
		if err != nil || n != 1 || dst[1] != rows[0] {
			t.Fatalf("draining subscriber = %d, %v", n, err)
		}
		clear(dst[1:])
	}
	if err := l.Append(p, rows); err != nil {
		t.Fatal(err)
	}
	clear(dst)
	if _, err := stalled.NextBatch(ctx, dst); !errors.Is(err, ErrLiveOverflow) {
		t.Fatalf("in-flight and queued batches did not overflow: %v", err)
	}
	if n, err := draining.NextBatch(ctx, dst); err != nil || n != 1 || dst[0] != rows[0] {
		t.Fatalf("fast subscriber lost its final row: %d, %v", n, err)
	}
}

func TestLiveDrainUsesPreparedRowCharges(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	s := subscribeLive(t, l)
	at := time.Unix(0, 0).UTC()
	rows := []store.Row{
		{TS: at, Line: strings.Repeat("x", maxLiveDrainBytes/2-liveRowBytes)},
		{TS: at, Line: strings.Repeat("y", maxLiveDrainBytes/2-liveRowBytes)},
		{TS: at, Line: "next"},
	}
	for _, row := range rows {
		appendFrameSearchRows(t, l, row)
	}
	var dst [3]store.Row
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, want := range [][]store.Row{rows[:2], rows[2:]} {
		n, err := s.NextBatch(ctx, dst[:])
		if err != nil || !slices.Equal(dst[:n], want) {
			t.Fatalf("drained %d rows, error %v, want %d exact rows", n, err, len(want))
		}
		clear(dst[:n])
	}
}

func TestLiveReplayRestartsWithinVerifiedFrame(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	a, ar := testBatch(t, "ignored prefix")
	b, br := testBatch(t, "escaped \" 雪\r\n")
	c, cr := testBatch(t, "after blank lines")
	d, dr := testBatch(t, "next frame")
	payload := []byte(strings.Join([]string{string(a), "", " \t", string(b), "", string(c), "", ""}, "\n"))
	if err := l.Append(payload, []store.Row{ar[0], br[0], cr[0]}); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(d, dr); err != nil {
		t.Fatal(err)
	}
	var scratch LiveReplayScratch
	read := func(from, through uint64, maxRows int) []store.Row {
		t.Helper()
		pin, err := l.Capture(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var got []store.Row
		err = scanLiveTestRows(t.Context(), &scratch, pin, from, through, func(ordinal uint64, row store.Row) (bool, error) {
			if ordinal != from+uint64(len(got)) {
				return false, errors.New("live replay skipped an ordinal")
			}
			if len(got) == maxRows {
				return false, nil
			}
			got = append(got, row)
			return true, nil
		})
		if err := errors.Join(err, pin.Release()); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := read(1, 4, 1); !slices.Equal(got, br) || scratch.next != 2 {
		t.Fatalf("first range returned %v and advanced to %d", got, scratch.next)
	}
	if got := read(2, 4, 0); len(got) != 0 || scratch.next != 2 {
		t.Fatalf("refused delivery returned %v and advanced to %d", got, scratch.next)
	}
	if got := read(2, 4, 2); !slices.Equal(got, []store.Row{cr[0], dr[0]}) || scratch.next != 4 {
		t.Fatalf("resumed range returned %v and advanced to %d", got, scratch.next)
	}
}

func TestLiveReplayDecodesEachWindowOnce(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	var payload []byte
	var rows []store.Row
	var recordBytes, firstRecordBytes uint64
	for _, line := range []string{
		strings.Repeat("a", liveReplayDecodeBytes/2),
		strings.Repeat("b", liveReplayDecodeBytes/2),
		strings.Repeat("雪", liveReplayDecodeBytes/2), // Larger than one decode window.
		"quoted \"text\"\\ with embedded\r\nnewline",
		"last record with no newline",
	} {
		wire, row := testBatch(t, line)
		payload = append(payload, '\n', ' ', '\t', '\n')
		record := bytes.TrimSuffix(wire, []byte{'\n'})
		if len(rows) == 0 {
			firstRecordBytes = uint64(len(record))
		}
		payload = append(payload, record...)
		recordBytes += uint64(len(record))
		rows = append(rows, row...)
	}
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	var scratch LiveReplayScratch
	c := mustCapture(t, l)
	const end = 5
	if err := scanLiveTestRows(t.Context(), &scratch, c, 0, end, func(uint64, store.Row) (bool, error) { return false, nil }); err != nil {
		t.Fatal(err)
	}
	// The first row was decoded and refused. A canceled call leaves that
	// row available for a retry and does not advance the verified cursor.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := scratch.ScanCachedRecords(ctx, 0, end, false, func(uint64, LiveReplayRecord) (bool, error) {
		t.Fatal("canceled replay visited a row")
		return false, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled replay returned %v", err)
	}
	// The first record filled its window and was decoded by Scan. Reusing
	// the verified window for single-row reads must decode every record once.
	decoded := firstRecordBytes
	for i, want := range rows {
		n, _, err := scratch.scanFrame(t.Context(), uint64(i+1), false, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
			row := record.Row
			if ordinal != uint64(i) || row != want {
				t.Fatalf("ordinal %d: received %d, exact match %t", i, ordinal, row == want)
			}
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 && n != 0 {
			t.Fatalf("retry decoded %d bytes for the already decoded first row", n)
		}
		decoded += n
	}
	if scratch.next != end || decoded != recordBytes {
		t.Fatalf("replayed through %d with %d decoded bytes, want %d and %d", scratch.next, decoded, end, recordBytes)
	}
}

func TestLiveReplayCompactRecordsPreserveOrdinalsAndLine(t *testing.T) {
	l := openLiveTestLog(t, t.TempDir())
	inputs := []struct {
		wire    string
		compact bool
	}{
		{`{"ts":"2026-01-02T00:00:00.001Z","line":"quoted \"text\" and a slash \\"}` + "\n", true},
		{` {"ts": "2026-01-02T00:00:00.010000Z", "line": "two\r\nlines"}` + "\n", false},
		{`{"ts":"2026-01-02T00:00:00.010000Z","line":"needs canonical time"}` + "\n", true},
		{`{"ts": "2026-01-02T00:00:00.000000Z", "line": "fixed-width zero\t<"}` + "\n", true},
		{`{"ts":"2026-01-02T00:00:00.000000001+00:00","line":"positive zero offset"}` + "\n", true},
		{`{"ts": "2026-01-02T00:00:00.000000000-00:00", "line": "negative zero offset"}` + "\n", true},
		{`{"ts":"2026-01-02T00:00:00Z","line":"two\r\nlines and <tag>&雪"}` + "\n", true},
		{`{"ts":"2026-01-02T01:00:00+01:00","line":"offset"}` + "\n", false},
		{`{"ts":"2026-01-02T00:00:00Z","line":"<tag>&雪\u2028"}` + "\n", true},
		{`{"ts":"2026-01-02T00:00:00Z","line":"legacy unpaired \ud800"}` + "\n", false},
		{`{"ts":"2026-01-02T00:00:00Z","line":"paired \uD83D\uDE00"}` + "\n", false},
		{`{"ts":"2026-01-02T00:00:00\u005a","line":"escaped timestamp"}` + "\n", false},
		{`{"line":"odd field order","ts":"2026-01-02T00:00:00Z"}` + "\n", false},
		{"\n \t\n" + `{"ts":"2026-01-02T00:00:00Z","line":"missing final newline"}`, true},
	}
	var want []store.Row
	for _, input := range inputs {
		data := []byte(input.wire)
		rows, err := store.Decode(data)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Append(data, rows); err != nil {
			t.Fatal(err)
		}
		want = append(want, rows...)
	}
	ctx := t.Context()
	end := uint64(len(want))
	var scratch LiveReplayScratch
	c := mustCapture(t, l)
	var records []LiveReplayRecord
	visit := func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		if ordinal != uint64(len(records)) {
			return false, errors.New("replay ordinal differs from delivery position")
		}
		record.JSON = bytes.Clone(record.JSON)
		records = append(records, record)
		return true, nil
	}
	// Leave the first verified record in scratch when the consumer runs
	// out of space. Resume it after releasing the only storage pin.
	err := scanLiveTestRecords(ctx, &scratch, c, 0, end, true, func(uint64, LiveReplayRecord) (bool, error) {
		return false, nil
	})
	if err := errors.Join(err, c.Release()); err != nil {
		t.Fatal(err)
	}
	if err := scratch.ScanCachedRecords(ctx, 0, end, true, visit); err != nil {
		t.Fatal(err)
	}
	if len(records) != len(inputs) {
		t.Fatalf("got %d records, want %d", len(records), len(inputs))
	}
	for i, record := range records {
		got := record.Row
		if (len(record.JSON) != 0) != inputs[i].compact {
			t.Fatalf("record %d compact=%t, want %t", i, len(record.JSON) != 0, inputs[i].compact)
		}
		if len(record.JSON) != 0 {
			if err := json.Unmarshal(record.JSON, &got); err != nil {
				t.Fatal(err)
			}
			wantPrefix := `{"ts":"` + want[i].TS.Format(time.RFC3339Nano) + `","line":"`
			if !bytes.HasPrefix(record.JSON, []byte(wantPrefix)) {
				t.Errorf("record %d retained noncanonical envelope: %q", i, record.JSON)
			}
		}
		if got != want[i] {
			t.Errorf("ordinal %d got %+v, want %+v", i, got, want[i])
		}
	}
}

func TestLiveReplayCompactsAroundUncommonRecordsInSameFrame(t *testing.T) {
	const canonical = `{"ts":"2026-01-02T00:00:00.000001Z","line":"quoted \"text\""}`
	const padded = `{"ts": "2026-01-02T00:00:00.010000+00:00", "line": "line\u003c\r\n"}`
	const normalized = `{"ts":"2026-01-02T00:00:00.01Z","line":"line\u003c\r\n"}`
	const odd = `{"line":"odd field order","ts":"2026-01-02T00:00:00Z"}`
	const surrogate = `{"ts":"2026-01-02T00:00:00Z","line":"legacy \ud800"}`
	input := canonical + "\n\n" + padded + "\n" + odd + "\r\n" + surrogate + "\n\t\n" + canonical
	wantWire := []string{canonical, normalized, "", "", canonical}
	payload := []byte(input)
	want, err := store.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	l := openLiveTestLog(t, t.TempDir())
	if err := l.Append(payload, want); err != nil {
		t.Fatal(err)
	}
	c := mustCapture(t, l)
	var scratch LiveReplayScratch
	next := uint64(0)
	ctx := t.Context()
	verify := func(ordinal uint64, record LiveReplayRecord) {
		t.Helper()
		if ordinal != next || ordinal >= uint64(len(want)) {
			t.Fatalf("ordinal = %d, want %d", ordinal, next)
		}
		if got := string(record.JSON); got != wantWire[ordinal] {
			t.Errorf("ordinal %d JSON = %q, want %q", ordinal, got, wantWire[ordinal])
		}
		row := record.Row
		if len(record.JSON) != 0 {
			if err := json.Unmarshal(record.JSON, &row); err != nil {
				t.Fatal(err)
			}
		}
		if row != want[ordinal] {
			t.Errorf("ordinal %d = %+v, want %+v", ordinal, row, want[ordinal])
		}
	}
	end := uint64(len(want))
	err = scanLiveTestRecords(ctx, &scratch, c, next, end, true, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		verify(ordinal, record)
		if ordinal == 1 {
			return false, nil
		}
		next++
		return true, nil
	})
	if err := errors.Join(err, c.Release()); err != nil {
		t.Fatal(err)
	}
	err = scratch.ScanCachedRecords(ctx, next, end, true, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		verify(ordinal, record)
		next++
		return true, nil
	})
	if err != nil || next != end {
		t.Fatalf("detached replay ended at %d, want %d (%v)", next, end, err)
	}
}

// Exercise the same stage/consume boundary as the retained listener. A staged
// window may end before through or leave a refused row for another call.
func scanLiveTestRecords(ctx context.Context, scratch *LiveReplayScratch, c *Capture, from, through uint64, compact bool, visit liveReplayVisitor) error {
	for from < through {
		if scratch.frameCount == 0 || scratch.next != from || from == scratch.frames[scratch.frameCount-1].through {
			if err := scratch.Stage(ctx, c, from, through, false); err != nil {
				return err
			}
		}
		if err := scratch.ScanCachedRecords(ctx, from, through, compact, visit); err != nil {
			return err
		}
		from = scratch.next
		if from < scratch.frames[scratch.frameCount-1].through {
			break
		}
	}
	return nil
}

func scanLiveTestRows(ctx context.Context, scratch *LiveReplayScratch, c *Capture, from, through uint64, visit func(uint64, store.Row) (bool, error)) error {
	return scanLiveTestRecords(ctx, scratch, c, from, through, false, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
		return visit(ordinal, record.Row)
	})
}

func TestLiveReplayStagedWindowBounds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		lineBytes, rows int
		wantFrames      int
		refilling       bool
	}{
		{name: "frame limit", rows: liveReplayReadFrames + 1, wantFrames: liveReplayReadFrames},
		{name: "byte limit", lineBytes: liveReplayReadBytes/3 - 128, rows: 4, wantFrames: 3},
		{name: "refill byte limit", lineBytes: liveReplayRefillBytes/3 - 128, rows: 4, wantFrames: 3, refilling: true},
		{name: "oversized first frame", lineBytes: liveReplayReadBytes + 1, rows: 2, wantFrames: 1},
		{name: "gap boundary", rows: 3, wantFrames: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			l := openLiveTestLog(t, t.TempDir())
			var want []store.Row
			for i := range tc.rows {
				payload, rows := testBatch(t, strings.Repeat("x", tc.lineBytes)+time.Unix(int64(i), 0).String())
				if err := l.Append(payload, rows); err != nil {
					t.Fatal(err)
				}
				want = append(want, rows...)
			}
			through := uint64(len(want))
			if tc.name == "gap boundary" {
				through--
			}
			pin := mustCapture(t, l)
			var scratch LiveReplayScratch
			if tc.name == "byte limit" {
				scratch.window = make([]byte, 0, liveReplayReadBytes*3/4)
			}
			if err := errors.Join(scratch.Stage(ctx, pin, 0, through, tc.refilling), pin.Release()); err != nil {
				t.Fatal(err)
			}
			if scratch.frameCount != tc.wantFrames {
				t.Fatalf("staged %d frames, want %d", scratch.frameCount, tc.wantFrames)
			}
			if capacity := cap(scratch.window); capacity > max(liveReplayReadBytes, len(scratch.window)) {
				t.Fatalf("staged %d WAL bytes with excess capacity %d", len(scratch.window), capacity)
			}
			for i := range tc.wantFrames {
				visited := 0
				err := scratch.ScanCachedRecords(ctx, uint64(i), through, true, func(ordinal uint64, record LiveReplayRecord) (bool, error) {
					if visited != 0 {
						return false, nil
					}
					visited++
					row := record.Row
					if len(record.JSON) != 0 {
						if err := json.Unmarshal(record.JSON, &row); err != nil {
							return false, err
						}
					}
					if ordinal != uint64(i) || row != want[i] {
						t.Fatalf("expected exact detached row %d, got ordinal %d with %d line bytes", i, ordinal, len(row.Line))
					}
					return true, nil
				})
				if err != nil || visited != 1 {
					t.Fatalf("row %d: visited %d, %v", i, visited, err)
				}
			}
			if err := scratch.ScanCachedRecords(ctx, uint64(tc.wantFrames), through, true, func(uint64, LiveReplayRecord) (bool, error) {
				t.Fatal("visited a frame beyond the staged window")
				return false, nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLiveReplayRejectsCorruptLaterFrameBeforeServingWindow(t *testing.T) {
	ctx := t.Context()
	l := openLiveTestLog(t, t.TempDir())
	for _, text := range []string{"intact", "corrupt"} {
		payload, rows := testBatch(t, text)
		if err := l.Append(payload, rows); err != nil {
			t.Fatal(err)
		}
	}
	pin := mustCapture(t, l)
	offset := pin.lease.frames[1].Start + frameHeader
	if n, err := l.f.(*os.File).WriteAt([]byte{'!'}, offset); n != 1 || err != nil {
		t.Fatalf("corrupt committed test payload: wrote %d, %v", n, err)
	}
	var scratch LiveReplayScratch
	readErr := scratch.Stage(ctx, pin, 0, 2, false)
	if err := pin.Release(); err != nil {
		t.Fatal(err)
	}
	if readErr == nil || !strings.Contains(readErr.Error(), "differs from committed frame") {
		t.Fatalf("stage accepted a corrupt frame: %v", readErr)
	}
	if err := scratch.ScanCachedRecords(ctx, 0, 2, true, func(uint64, LiveReplayRecord) (bool, error) {
		t.Fatal("exposed rows from an unverified window")
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
}
