package wal

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

func openFrameSearchTestLog(t *testing.T, dir string, recover func(*Log) error) *Log {
	t.Helper()
	l, err := OpenRuntime(dir, recover)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeLog(t, l) })
	return l
}

func recoverOrdinarySearchTest(l *Log) error { return l.OpenOrdinary(nil) }

func appendSearchLine(t *testing.T, l *Log, line string) {
	t.Helper()
	payload, rows := testBatch(t, line)
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
}

func appendFrameSearchRows(t *testing.T, l *Log, rows ...store.Row) {
	t.Helper()
	var payload []byte
	for _, row := range rows {
		encoded, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		payload = append(append(payload, encoded...), '\n')
	}
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
}

func scanSearchTest(c *Capture, literal string) ([]store.Row, error) {
	var rows []store.Row
	err := c.ScanLiteral(context.Background(), time.Time{}, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), literal, nil, nil, func(_ uint64, row store.Row) error {
		rows = append(rows, row)
		return nil
	})
	return rows, err
}

func TestFrameScanBoundsArePinnedAndUseHalfOpenTime(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	next := base.Add(time.Second)
	initial := mustCapture(t, l)
	appendFrameSearchRows(t, l, store.Row{TS: next, Line: "live"})
	first := mustCapture(t, l)
	appendFrameSearchRows(t, l, store.Row{TS: base, Line: "backfill"})
	last := mustCapture(t, l)
	for _, tc := range []struct {
		name       string
		start, end time.Time
		capture    *Capture
		want       bool
	}{
		{"empty capture", base, next.Add(time.Nanosecond), initial, false},
		{"empty window", next, next, first, false},
		{"exclusive end", base, next, first, false},
		{"inclusive start", next, next.Add(time.Nanosecond), first, true},
		{"late append in newer capture", base, next, last, true},
		{"later than tail", next.Add(time.Nanosecond), next.Add(time.Second), last, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, line := tc.capture.ScanBoundsInRange(tc.start, tc.end)
			if (frame != 0) != tc.want || (line != 0) != tc.want {
				t.Fatalf("range bounds = %d bytes frame, %d bytes line, want overlap %v", frame, line, tc.want)
			}
			if tc.capture == last {
				if f, n := l.ScanBoundsInRange(tc.start, tc.end); f != frame || n != line {
					t.Fatalf("preflight = (%d,%d), captured = (%d,%d)", f, n, frame, line)
				}
			}
		})
	}
}

func TestQueryScanBoundsLimitsUnrelatedWALFrames(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Microsecond)
	large := strings.Repeat("unrelated payload ", 8<<10)
	// Use reverse append order so the bound must account for multiple
	// time runs and exclude the large frame at the exact upper bound.
	appendFrameSearchRows(t, l, store.Row{TS: end, Line: large})
	appendFrameSearchRows(t, l, store.Row{TS: start, Line: "hit"})
	pinned := mustCapture(t, l)
	appendFrameSearchRows(t, l, store.Row{TS: start, Line: large})
	cases := []struct {
		name  string
		bound func(time.Time, time.Time) (int, int)
		start time.Time
		end   time.Time
		line  int
	}{
		{"pinned narrow", pinned.QueryScanBounds, start, end, len("hit")},
		{"pinned upper bound", pinned.QueryScanBounds, end, end.Add(time.Nanosecond), len(large)},
		{"pinned gap", pinned.QueryScanBounds, start.Add(time.Nanosecond), end, 0},
		{"preflight after new commit", l.QueryScanBounds, start, end, len(large)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frame, line := tc.bound(tc.start, tc.end)
			if (frame == 0) != (tc.line == 0) || line != tc.line {
				t.Fatalf("query bounds = (%d, %d), want line bound %d", frame, line, tc.line)
			}
		})
	}
}

func TestQueryScanBoundsFallsBackWhenPlanningExhaustsBudget(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	lease := &captureLease{}
	var previous *Frame
	for i := range 200 {
		at, size, line := ts, 128, 64
		if i == 199 {
			at, size, line = ts.Add(time.Second), 2<<20, 1<<20
		}
		start := int64(i) * 128
		f := Frame{Start: start, End: start + int64(size), MinTime: at, MaxTime: at, Ordered: true, MaxLineBytes: line}
		lease.bounds.add(f, previous)
		lease.frames = append(lease.frames, f)
		previous = &lease.frames[i]
	}
	frame, line := (&Capture{lease: lease}).QueryScanBounds(ts, ts.Add(time.Nanosecond))
	if frame != lease.bounds.frameBytes || line != lease.bounds.lineBytes {
		t.Fatalf("partial planning returned (%d,%d), want conservative bounds %+v", frame, line, lease.bounds)
	}
}

func TestFrameTimeIndexPrunesBackfillOverflowAcrossCaptures(t *testing.T) {
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	var lease captureLease
	add := func(at time.Time) {
		var previous *Frame
		if n := len(lease.frames); n != 0 {
			previous = &lease.frames[n-1]
		}
		id := uint64(len(lease.frames))
		frame := Frame{MinTime: at, MaxTime: at, Ordered: true, FirstOrdinal: id, NextOrdinal: id + 1}
		lease.bounds.add(frame, previous)
		lease.times.add(frame, lease.frames)
		lease.frames = append(lease.frames, frame)
	}
	// Descending timestamps fill the monotone runs and then overflow.
	for i := range len(lease.times.runs) + 3*frameTimeWindowSize - 1 {
		add(base.Add(time.Duration(200-i) * time.Second))
	}
	before := lease
	add(base)
	add(base)
	if len(lease.times.windows) != 3 || len(before.times.windows) != 2 {
		t.Fatalf("overflow window counts changed: captured=%d current=%d", len(before.times.windows), len(lease.times.windows))
	}
	for _, test := range []struct {
		name   string
		lease  *captureLease
		want   int
		budget uint64
	}{
		{name: "captured before backfill", lease: &before, budget: 2},
		{name: "both boundary ties", lease: &lease, want: 2, budget: 60},
	} {
		t.Run(test.name, func(t *testing.T) {
			capture := Capture{lease: test.lease}
			work := store.NewQueryWork(t.Context(), test.budget)
			matches := 0
			err := capture.visitLiteralFrames(base, base.Add(time.Second), work, func(f *Frame) error {
				if err := work.Charge(1); err != nil {
					return err
				}
				if f.MinTime.Equal(base) {
					matches++
				}
				return nil
			})
			if err != nil || matches != test.want {
				t.Fatalf("got %d matches, err=%v, want %d", matches, err, test.want)
			}
		})
	}
}

func TestFrameLiteralSeeksInterleavedTimes(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Second)
	const literal = "café"
	original := store.Row{TS: start, Line: " café \"original\" "}
	for i := range 96 {
		appendFrameSearchRows(t, l, store.Row{TS: end.Add(time.Duration(i) * time.Second), Line: "café future"})
		if i == 0 {
			// Time is unordered within and between frames. Only the two
			// identical lower-bound rows match.
			appendFrameSearchRows(t, l, store.Row{TS: end, Line: "café at upper bound"},
				original, original, store.Row{TS: start, Line: "CAFÉ"})
		}
	}
	c := mustCapture(t, l)
	if c.Ordered() {
		t.Fatal("expected an unordered tail")
	}
	visits := 0
	if err := c.visitLiteralFrames(start, end, nil, func(*Frame) error {
		visits++
		return nil
	}); err != nil || visits != 1 {
		t.Fatalf("visited %d of %d frames, err=%v; want one frame", visits, c.FrameCount(), err)
	}

	for _, tc := range []struct {
		name    string
		literal string
		after   *store.TailPosition
		budget  uint64
		want    []uint64
		wantErr error
	}{
		{name: "case-sensitive duplicates", literal: literal, budget: 64, want: []uint64{2, 3}},
		{name: "exclusive cursor tie", literal: literal, after: &store.TailPosition{Time: start, Ordinal: 2}, budget: 64, want: []uint64{3}},
		{name: "miss", literal: "absent", budget: 64},
		{name: "seek budget", literal: literal, budget: 1, wantErr: store.ErrQueryWorkExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []uint64
			work := store.NewQueryWork(t.Context(), tc.budget)
			err := c.ScanLiteral(t.Context(), start, end, tc.literal, tc.after, work, func(ordinal uint64, row store.Row) error {
				if row != original {
					t.Fatalf("row %d = %#v, want %#v", ordinal, row, original)
				}
				got = append(got, ordinal)
				return nil
			})
			if !errors.Is(err, tc.wantErr) || !slices.Equal(got, tc.want) {
				t.Fatalf("scan got %v, %v, want %v, %v", got, err, tc.want, tc.wantErr)
			}
		})
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	visited := 0
	err := c.ScanLiteral(ctx, start, end, literal, nil, nil, func(uint64, store.Row) error {
		visited++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || visited != 1 {
		t.Fatalf("canceled scan visited %d rows, err=%v", visited, err)
	}

	// An older view with missing time or gram metadata still scans exactly.
	c.lease.times = frameTimeIndex{}
	frames := slices.Clone(c.lease.frames)
	frames[1].search = nil
	c.lease.frames = frames
	if got, err := scanSearchTest(c, original.Line); err != nil || !slices.Equal(got, []store.Row{original, original}) {
		t.Fatalf("fallback scan = %v, %v", got, err)
	}
}

func TestFrameTimeIndexOverflow(t *testing.T) {
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	c := &Capture{lease: &captureLease{bounds: frameBounds{unordered: true}}}
	for i := range len(c.lease.times.runs) + 1 {
		// Decreasing maxima require separate runs even when the starts tie.
		frame := Frame{MinTime: base, MaxTime: base.Add(time.Duration(10-i) * time.Second)}
		var previous *Frame
		if i != 0 {
			previous = &c.lease.frames[i-1]
		}
		c.lease.bounds.add(frame, previous)
		c.lease.times.add(frame, c.lease.frames)
		c.lease.frames = append(c.lease.frames, frame)
	}
	want := c.lease.frames[len(c.lease.frames)-1]
	if len(c.lease.times.overflow) != 1 {
		t.Fatalf("expected one overflow frame, got %v", c.lease.times.overflow)
	}
	start := want.MaxTime.Add(time.Nanosecond)
	seen := false
	err := c.visitLiteralFrames(start, start.Add(time.Nanosecond), nil, func(frame *Frame) error {
		seen = seen || frame.MaxTime.Equal(want.MaxTime)
		return nil
	})
	if err != nil || !seen {
		t.Fatalf("overflow did not reach the exact frame check, seen=%t err=%v", seen, err)
	}
}

func TestFrameSearchAppendAndOrdinaryRecovery(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	before := mustCapture(t, l)
	payload := []byte("{\"ts\":\"2025-01-01T00:00:00Z\",\"line\":\"left\\u2603\\u0000needle\\nRESET code=OOM cost=\\u20ac unit=\\u00b5 marker=E7 Z E502C F502A F502B E502A\"}\n")
	rows, err := store.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	const collision = "6K h0 d+ a9n bdc cak code=oom marker=e7 z E502C F502A F502B"
	appendSearchLine(t, l, collision) // False positives for E7 and OOM.
	if before.FrameCount() != 0 {
		t.Fatal("append changed a preceding capture's membership")
	}
	check := func(t *testing.T, c *Capture) {
		t.Helper()
		if got := c.FrameCount(); got != 2 {
			t.Fatalf("capture has %d frames, want 2", got)
		}
		for _, literal := range []string{"?", "Z9", "E502B"} {
			absent := store.PrepareRetainedByteGramProbes(nil, literal)
			for i, frame := range c.lease.frames {
				if frame.MayContain(absent) {
					t.Fatalf("frame %d did not prune %q", i, literal)
				}
			}
			t.Logf("%q selects 0/2 frames", literal)
		}
		for _, fragment := range []string{"E502", "502A", "502B"} {
			probes := store.PrepareRetainedByteGramProbes(nil, fragment)
			for i, frame := range c.lease.frames {
				if !frame.MayContain(probes) {
					t.Fatalf("frame %d lacks four-byte baseline fragment %q", i, fragment)
				}
			}
		}
		if c.lease.frames[1].MayContain(store.PrepareRetainedByteGramProbes(nil, "E502A")) {
			t.Fatal("five-byte hit admitted the near-miss frame")
		}
		t.Log("E502A selects 1/2 frames, each four-byte fragment selects 2/2")
		for _, tc := range []struct {
			literal  string
			possible bool
			match    bool
		}{
			{"☃\x00needle\nRESET", true, true},
			{"needle", true, true},
			{"NEEDLE", false, false},
			{`\u2603`, false, false},
			{"Z", true, true},
			{"?", false, false},
			{"\x00", true, true},
			{"E7", true, true},
			{"µ", true, true},
			{"\x00n", true, true},
			{"OOM", true, true},
			{"EIO", false, false},
			{"€", true, true},
			{"SET", true, true},
			{"E502A", true, true},
			{"E502B", false, false},
		} {
			frame := c.lease.frames[0]
			if got := frame.MayContain(store.PrepareRetainedByteGramProbes(nil, tc.literal)); got != tc.possible {
				t.Errorf("MayContain(%q) = %t, want %t", tc.literal, got, tc.possible)
			}
			got, err := scanSearchTest(c, tc.literal)
			var want []store.Row
			if tc.match {
				want = rows
			}
			if err != nil || !slices.Equal(got, want) {
				t.Errorf("scan %q = %v, %v, want %v", tc.literal, got, err, want)
			}
		}
		for _, literal := range []string{"E7", "OOM"} {
			if !c.lease.frames[1].MayContain(store.PrepareRetainedByteGramProbes(nil, literal)) {
				t.Fatalf("second frame must be a false-positive candidate for %q", literal)
			}
		}
		if c.lease.frames[0].MayContain(store.PrepareRetainedByteGramProbes(nil, "z")) {
			t.Fatal("uppercase-only frame admitted the lowercase probe")
		}
		for _, literal := range []string{"z", "e7", "oom"} {
			lower, err := scanSearchTest(c, literal)
			if err != nil || len(lower) != 1 || lower[0].Line != collision {
				t.Fatalf("lowercase query %q = %v, %v", literal, lower, err)
			}
		}
	}
	live := mustCapture(t, l)
	t.Run("committed", func(t *testing.T) { check(t, live) })
	closeLog(t, l)
	l = openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	t.Run("recovered", func(t *testing.T) { check(t, mustCapture(t, l)) })
}

func TestFrameSearchPrunesBeforeReadAndChecksCandidates(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	appendSearchLine(t, l, "routine noise")
	appendSearchLine(t, l, "incident marker OOM")
	c := mustCapture(t, l)
	if n, err := l.f.(*os.File).WriteAt([]byte("!"), c.lease.frames[0].Start+frameHeader); n != 1 || err != nil {
		t.Fatalf("corrupt committed test payload: wrote %d, %v", n, err)
	}
	for _, literal := range []string{"M", "OM", "OOM", "incident marker"} {
		found, err := scanSearchTest(c, literal)
		if err != nil || len(found) != 1 || found[0].Line != "incident marker OOM" {
			t.Fatalf("scan %q through pruned frame = %v, %v", literal, found, err)
		}
	}
	if found, err := scanSearchTest(c, "Z"); err != nil || len(found) != 0 {
		t.Fatalf("absent scan through pruned frames = %v, %v", found, err)
	}
	for _, literal := range []string{"routine", "noise", "noi", "no", "n", ""} {
		if _, err := scanSearchTest(c, literal); err == nil || !strings.Contains(err.Error(), "invalid WAL checksum") {
			t.Errorf("scan %q: got %v, want checksum error", literal, err)
		}
	}
}

func TestReadWholeFrameVerifiesHeaderAndPayload(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt int64
	}{
		{"header", 8},
		{"payload", frameHeader},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			payload, rows := testBatch(t, strings.Repeat("query text ", 8<<10))
			if err := l.Append(payload, rows); err != nil {
				t.Fatal(err)
			}
			query := func(l *Log) {
				t.Helper()
				c := mustCapture(t, l)
				got, err := c.ReadWholeFrame(t.Context(), rows[0].TS, rows[0].TS.Add(time.Second), 1, len(payload), nil, nil)
				defer got.Release()
				if err != nil || got.Rows != 1 || string(got.Payload()) != string(payload) {
					t.Fatalf("whole frame rows=%d size=%d err=%v", got.Rows, len(got.Payload()), err)
				}
			}
			query(l)
			closeLog(t, l)
			l = openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			query(l)
			c := mustCapture(t, l)
			if n, err := l.f.(*os.File).WriteAt([]byte{'!'}, c.lease.frames[0].Start+tc.corrupt); n != 1 || err != nil {
				t.Fatalf("corrupt frame: wrote %d, %v", n, err)
			}
			got, err := c.ReadWholeFrame(t.Context(), rows[0].TS, rows[0].TS.Add(time.Second), 1, len(payload), nil, nil)
			defer got.Release()
			if err == nil || !strings.Contains(err.Error(), "differs from committed frame") || got.Payload() != nil {
				t.Fatalf("accepted changed frame: rows=%d err=%v", got.Rows, err)
			}
		})
	}
}

func TestReadWholeFrameChecksMetadataBeforeGuard(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	last := start.Add(time.Millisecond)
	end := last.Add(time.Nanosecond)
	line := strings.Repeat("a", 32<<10)
	appendFrameSearchRows(t, l, store.Row{TS: start, Line: line}, store.Row{TS: last, Line: line})
	captured := mustCapture(t, l)
	frame := captured.lease.frames[0]
	payloadBytes := int(frame.End - frame.Start - frameHeader)
	appendFrameSearchRows(t, l, store.Row{TS: end, Line: "future"})
	adjacent := mustCapture(t, l)
	appendFrameSearchRows(t, l, store.Row{TS: last, Line: "backdated tie"})
	overlapping := mustCapture(t, l)

	for _, tc := range []struct {
		name       string
		capture    *Capture
		start, end time.Time
		rows, size int
		guard      bool
	}{
		{"pinned single frame", captured, start, end, 2, payloadBytes, true},
		{"adjacent suffix at exclusive end", adjacent, start, end, 2, payloadBytes, true},
		{"additional backdated frame", overlapping, start, end, 2, payloadBytes, false},
		{"before tail", captured, start.Add(-time.Second), start, 2, payloadBytes, false},
		{"after tail", captured, end, end.Add(time.Second), 2, payloadBytes, false},
		{"partial lower bound", captured, last, end, 2, payloadBytes, false},
		{"partial upper bound", captured, start, last, 2, payloadBytes, false},
		{"row limit", captured, start, end, 1, payloadBytes, false},
		{"byte limit", captured, start, end, 2, payloadBytes - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := 0
			result, err := tc.capture.ReadWholeFrame(t.Context(), tc.start, tc.end, tc.rows, tc.size, nil, func() (bool, error) {
				called++
				return true, nil
			})
			defer result.Release()
			if err != nil || called > 1 || (called == 1) != tc.guard || (result.Payload() != nil) != tc.guard {
				t.Fatalf("guard calls=%d, returned %d bytes: %v", called, len(result.Payload()), err)
			}
		})
	}

	// Refusing an eligible frame must avoid reading even a corrupt extent.
	if n, err := l.f.(*os.File).WriteAt([]byte{'!'}, frame.Start+frameHeader); n != 1 || err != nil {
		t.Fatalf("corrupt frame: wrote %d, %v", n, err)
	}
	result, err := captured.ReadWholeFrame(t.Context(), start, end, 2, payloadBytes, nil, func() (bool, error) {
		return false, nil
	})
	defer result.Release()
	if err != nil || result.Payload() != nil {
		t.Fatalf("guard refusal returned %d bytes: %v", len(result.Payload()), err)
	}
	guardErr := errors.New("guard failed")
	result, err = captured.ReadWholeFrame(t.Context(), start, end, 2, payloadBytes, nil, func() (bool, error) {
		return false, guardErr
	})
	if !errors.Is(err, guardErr) || result.Payload() != nil {
		t.Fatalf("guard error returned %d bytes: %v", len(result.Payload()), err)
	}
}

func TestFrameSearchRequiresExactLongLiteral(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	// Each nine-byte window is present in the frame, across two rows.
	payload := []byte("{\"ts\":\"2025-01-01T00:00:00Z\",\"line\":\"needle78!\"}\n" +
		"{\"ts\":\"2025-01-01T00:00:01Z\",\"line\":\"eedle78!?\"}\n")
	rows, err := store.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	c := mustCapture(t, l)
	const literal = "needle78!?"
	if !c.lease.frames[0].MayContain(store.PrepareRetainedByteGramProbes(nil, literal)) {
		t.Fatal("nine-byte windows in separate rows must allow exact scanning")
	}
	if got, err := scanSearchTest(c, literal); err != nil || len(got) != 0 {
		t.Fatalf("scan %q = %v, %v, want exact miss", literal, got, err)
	}
}

func TestFrameSearchRetargetAndSelectedRecovery(t *testing.T) {
	baseline := frameSearchBytes.Load()
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	const hit, miss = "E7142AX9Q-retry", "E7142BX9Q-retry"
	var windows []string
	for _, literal := range []string{hit, miss} {
		for i := 0; i+8 <= len(literal); i++ {
			windows = append(windows, literal[i:i+8])
		}
	}
	decoys := strings.Join(windows, " ")
	fullBytes := int64(store.RetainedByteGramsThroughNine.BitmapBytes())
	surviving := decoys + " incident=" + hit
	appendFrameSearchRows(t, l, store.Row{TS: time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC), Line: decoys})
	appendSearchLine(t, l, surviving)
	old := mustCapture(t, l)
	if old.Ordered() {
		t.Fatal("expected to retain an unordered predecessor")
	}
	cutoff, ok := old.Cutoff(1)
	if !ok {
		t.Fatal("missing first frame boundary")
	}
	a := Authority{Generation: strings.Repeat("a", 64), CoveredOffset: cutoff, NextOrdinal: 1,
		CommittedEnd: old.CommittedEnd(), CommittedOrdinal: old.NextOrdinal()}
	wrong := a
	wrong.CommittedOrdinal++
	if _, err := l.Activate(t.Context(), wrong, old); err == nil || !strings.Contains(err.Error(), "ordinal mismatch") {
		t.Fatalf("invalid replacement: %v", err)
	}
	if got := frameSearchBytes.Load() - baseline; got != 2*fullBytes {
		t.Fatalf("failed staging left %d charged bytes", got)
	}
	retired, err := l.Activate(t.Context(), a, old)
	if err != nil {
		t.Fatal(err)
	}
	absent := store.PrepareRetainedByteGramProbes(nil, miss)
	present := store.PrepareRetainedByteGramProbes(nil, hit)
	fresh := mustCapture(t, l)
	if fresh.FrameCount() != 1 || fresh.lease.frames[0].MayContain(absent) || old.FrameCount() != 2 ||
		old.lease.frames[1].MayContain(absent) || !fresh.lease.frames[0].MayContain(present) {
		t.Fatal("retarget changed held membership or lost pruning")
	}
	if got := frameSearchBytes.Load() - baseline; got != 3*fullBytes {
		t.Fatalf("pinned predecessor and selected successor charge = %d bytes", got)
	}
	// Keep the old summary live through an admitted scan even when its
	// capture is released from another goroutine.
	started, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		seen := 0
		err := old.ScanLiteral(t.Context(), time.Time{}, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
			decoys[:8], nil, nil, func(ordinal uint64, _ store.Row) error {
				if ordinal == 0 {
					close(started)
					<-resume
				}
				seen++
				return nil
			})
		if err == nil && seen != 2 {
			err = errors.New("in-flight scan lost captured rows")
		}
		done <- err
	}()
	defer func() { close(resume) }()
	waitCaptureTest(t, started)
	if err := old.Release(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-retired.Drained:
		t.Fatal("tail drained while its scan was still admitted")
	default:
	}
	resume <- struct{}{}
	if err := waitCaptureTest(t, done); err != nil {
		t.Fatal(err)
	}
	waitCaptureTest(t, retired.Drained)
	if got := frameSearchBytes.Load() - baseline; got != fullBytes || !old.lease.frames[1].MayContain(absent) {
		t.Fatalf("drained tail left summary backing, charge = %d bytes", got)
	}
	if err := fresh.Release(); err != nil {
		t.Fatal(err)
	}
	closeLog(t, l)
	if got := frameSearchBytes.Load(); got != baseline {
		t.Fatalf("closed log charge = %d, baseline %d", got, baseline)
	}
	recoverSelected := func(validate func(*Capture) error) func(*Log) error {
		return func(l *Log) error {
			a, err := l.ReadAuthority()
			if err != nil {
				return err
			}
			return l.OpenSelected(a, validate)
		}
	}
	rejected := errors.New("test generation validation failure")
	if failed, err := OpenRuntime(dir, recoverSelected(func(*Capture) error { return rejected })); !errors.Is(err, rejected) {
		if failed != nil {
			err = errors.Join(err, failed.Close())
		}
		t.Fatalf("failed selected recovery = %v", err)
	}
	if got := frameSearchBytes.Load(); got != baseline {
		t.Fatalf("failed selected recovery charge = %d, baseline %d", got, baseline)
	}
	reopened := openFrameSearchTestLog(t, dir, recoverSelected(func(*Capture) error { return nil }))
	selected := mustCapture(t, reopened)
	if selected.FrameCount() != 1 || selected.lease.frames[0].MayContain(absent) {
		t.Fatal("selected recovery lost pruning")
	}
	if rows, err := scanSearchTest(selected, hit); err != nil || len(rows) != 1 || rows[0].Line != surviving {
		t.Fatalf("selected recovery query = %v, %v", rows, err)
	}
}

func TestFrameSearchBudgetFallbackAndAppendRollback(t *testing.T) {
	shortBytes := int64(store.RetainedByteGramsThroughSix.BitmapBytes())
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	before := frameSearchBytes.Load()
	file := &failingFile{File: l.f.(*os.File)}
	l.f = file
	failedPayload, failedRows := testBatch(t, "unfinished E7142AX-retry")
	rollback := func(wantBytes int64) {
		t.Helper()
		file.syncFail = true
		if err := l.Append(failedPayload, failedRows); err == nil || !strings.Contains(err.Error(), "sync failure") || errors.Is(err, ErrUncertain) {
			t.Fatalf("failed append = %v, want clean sync rollback", err)
		}
		if got := frameSearchBytes.Load(); got != wantBytes {
			t.Fatalf("failed append left %d summary bytes charged, want %d", got, wantBytes)
		}
	}
	rollback(before)
	var pressure frameSearch
	defer pressure.release()
	const releaseFrames = 128 // 12,288 rows in batches of 96.
	fullBytes := store.RetainedByteGramsThroughNine.BitmapBytes()
	for i := range releaseFrames {
		summary := pressure.prepare()
		if summary == nil || summary.filter.BitmapBytes() != fullBytes {
			t.Fatalf("frame %d lost through-nine coverage", i)
		}
	}
	if got, want := frameSearchBytes.Load()-before, int64(releaseFrames*fullBytes); got != want {
		t.Fatalf("release workload holds %d bitmap bytes, want %d", got, want)
	}
	t.Logf("%d through-nine WAL summaries hold %d bitmap bytes", releaseFrames, frameSearchBytes.Load()-before)
	for _, step := range []struct {
		tier  store.RetainedByteGramTier
		limit int64
	}{
		{store.RetainedByteGramsThroughNine, frameSearchNineByteLimit},
		{store.RetainedByteGramsThroughEight, frameSearchEightByteLimit},
		{store.RetainedByteGramsThroughSeven, frameSearchSevenByteLimit},
	} {
		size := step.tier.BitmapBytes()
		for frameSearchBytes.Load()+int64(size) <= step.limit {
			if summary := pressure.prepare(); summary == nil || summary.filter.BitmapBytes() != size {
				t.Fatalf("tier %d lost coverage before %d-byte limit", step.tier, step.limit)
			}
		}
	}
	for frameSearchBytes.Load() < frameSearchByteLimit-shortBytes {
		if pressure.prepare() == nil {
			t.Fatal("summary capacity exhausted early")
		}
	}
	rollback(frameSearchByteLimit - shortBytes)
	_, rows := testBatch(t, "needle")
	appendSearchLine(t, l, "E7142B-cancel F7142BX-retry noise")
	appendSearchLine(t, l, "needle")
	c := mustCapture(t, l)
	probes := store.PrepareRetainedByteGramProbes(nil, "needle")
	if c.FrameCount() != 2 || c.lease.frames[0].MayContain(probes) || !c.lease.frames[1].MayContain(probes) ||
		c.lease.frames[1].search != nil || frameSearchBytes.Load() != frameSearchByteLimit {
		t.Fatal("full budget did not retain summary coverage and use conservative fallback")
	}
	if got, err := scanSearchTest(c, "needle"); err != nil || !slices.Equal(got, rows) {
		t.Fatalf("exact fallback = %v, %v, want %v", got, err, rows)
	}
	oneByte := store.PrepareRetainedByteGramProbes(nil, "d")
	if c.lease.frames[0].MayContain(oneByte) || !c.lease.frames[1].MayContain(oneByte) {
		t.Fatal("single-byte probe did not prune the summarized frame and allow fallback")
	}
	if got, err := scanSearchTest(c, "d"); err != nil || !slices.Equal(got, rows) {
		t.Fatalf("single-byte fallback = %v, %v, want %v", got, err, rows)
	}
	long := store.PrepareRetainedByteGramProbes(nil, "E7142BX")
	if c.lease.frames[0].search.filter.BitmapBytes() != int(shortBytes) || !c.lease.frames[0].MayContain(long) {
		t.Fatal("six-byte fragments must admit exact verification when seven-byte backing is unavailable")
	}
	if got, err := scanSearchTest(c, "E7142BX"); err != nil || len(got) != 0 {
		t.Fatalf("seven-byte fallback = %v, %v, want exact miss", got, err)
	}
	a := Authority{Generation: strings.Repeat("a", 64), CoveredOffset: int64(len(magic)),
		CommittedEnd: c.CommittedEnd(), CommittedOrdinal: c.NextOrdinal()}
	retired, err := l.Activate(t.Context(), a, c)
	if err != nil {
		t.Fatal(err)
	}
	fresh := mustCapture(t, l)
	if fresh.FrameCount() != 2 || !fresh.lease.frames[0].MayContain(probes) || frameSearchBytes.Load() != frameSearchByteLimit {
		t.Fatal("staged successor exceeded the cap or used the predecessor's reservation")
	}
	if err := c.Release(); err != nil {
		t.Fatal(err)
	}
	waitCaptureTest(t, retired.Drained)
	appendSearchLine(t, l, "more noise")
	next := mustCapture(t, l)
	if next.lease.frames[2].MayContain(probes) || !next.lease.frames[0].MayContain(probes) ||
		frameSearchBytes.Load() != frameSearchByteLimit {
		t.Fatal("drain failed to restore summary capacity or changed published fallback")
	}
}
