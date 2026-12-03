package wal

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestPreparedBatchCrossesTailReplacement(t *testing.T) {
	baseline := frameSearchBytes.Load()
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	if err := l.EnableEventSearch(t.Context()); err != nil {
		t.Fatal(err)
	}
	payload, rows := testBatch(t, "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2")
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	checkpoint := mustCapture(t, l)
	if err := l.Append(payload, rows); err != nil {
		t.Fatal(err)
	}
	predecessor := mustCapture(t, l)
	batchPayload := []byte("\n" + string(payload) + "\r\n \t\n" + string(payload))
	validated, err := store.DecodeValidatedBatch(batchPayload)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := l.beginPreparation(nil, int64(len(batchPayload))+frameHeader)
	if err != nil {
		t.Fatal(err)
	}
	batch, prepErr := l.prepareValidatedBatch(validated, opts)
	pending := true
	defer func() {
		if pending {
			_ = l.finishPreparation(batch, errors.New("test abandoned preparation"))
		}
	}()
	if prepErr != nil || len(batch.postings) == 0 || batch.frame.search == nil {
		t.Fatalf("incomplete preparation: %v", prepErr)
	}
	if batch.frame.Start != 0 || batch.frame.FirstOrdinal != 0 || batch.frame.NextOrdinal != 2 {
		t.Fatalf("unexpected relative frame: %+v", batch.frame)
	}
	before := frameSearchBytes.Load()
	a := Authority{Generation: strings.Repeat("a", 64),
		CoveredOffset: checkpoint.CommittedEnd(), NextOrdinal: checkpoint.NextOrdinal(),
		CommittedEnd: checkpoint.CommittedEnd(), CommittedOrdinal: checkpoint.NextOrdinal(),
		SuffixSHA256: fmt.Sprintf("%x", sha256.Sum256(nil)),
	}
	selectTail := func() (RetiredTail, error) {
		r := l.BeginReplacement()
		defer r.Close()
		return r.Select(t.Context(), a, "")
	}
	// Replace an acknowledged record with a different well-formed record and
	// valid CRCs. Even the portion appended after the cutoff's capture must
	// match what produced the frame metadata and posting spool.
	f := l.f.(*os.File)
	altered := []byte(strings.Replace(string(payload), "ana", "bob", 1))
	if n, err := f.WriteAt(replayTestFrame(altered), a.CoveredOffset); err != nil || n != len(payload)+frameHeader {
		t.Fatalf("corrupt late frame: %d bytes, %v", n, err)
	}
	if _, err := selectTail(); err == nil || !strings.Contains(err.Error(), "differs from committed frame") {
		t.Fatalf("selection accepted a modified late frame: %v", err)
	}
	if n, err := f.WriteAt(replayTestFrame(payload), a.CoveredOffset); err != nil || n != len(payload)+frameHeader {
		t.Fatalf("restore late frame: %d bytes, %v", n, err)
	}
	retired, err := selectTail()
	if err != nil {
		t.Fatal(err)
	}
	if got := frameSearchBytes.Load(); got != before {
		t.Fatalf("replacement changed bitmap charge from %d to %d", before, got)
	}
	pending = false
	if err := l.finishPreparation(batch, prepErr); err != nil {
		t.Fatal(err)
	}
	current := mustCapture(t, l)
	frames := current.lease.frames
	if len(frames) != 2 || current.Identity() == predecessor.Identity() ||
		frames[0].search != predecessor.lease.frames[1].search || frames[1].search != batch.frame.search ||
		frames[0].eventBase != 0 || frames[1].FirstOrdinal != 2 || current.NextOrdinal() != 4 {
		t.Fatalf("unexpected replacement frames: %+v", frames)
	}
	key := (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: ingest.Failure}}).TailIndexKey()
	start, end := rows[0].TS, rows[0].TS.Add(time.Second)
	check := func(c *Capture, want []uint64) {
		t.Helper()
		var got []uint64
		err := c.EventRuns(start, end, nil, func(run ingest.EventRun) error {
			for i := 0; i < run.Count; i++ {
				p, err := run.Read(i, nil)
				if err != nil {
					return err
				}
				if p.Key == key {
					row, err := run.Load(p, nil)
					if err != nil {
						return err
					}
					if row != rows[0] {
						t.Errorf("indexed row = %+v, want %+v", row, rows[0])
					}
					got = append(got, p.Ordinal)
				}
			}
			return nil
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("event ordinals = %v, want %v: %v", got, want, err)
		}
	}
	check(predecessor, []uint64{0, 1})
	check(current, []uint64{1, 2, 3})
	probes := store.PrepareRetainedByteGramProbes(nil, "missing-needle")
	if err := errors.Join(checkpoint.Release(), predecessor.Release()); err != nil {
		t.Fatal(err)
	}
	await(t, retired.Drained)
	if frames[0].MayContain(probes) || frames[1].MayContain(probes) {
		t.Fatal("retired tail drain dropped a live filter")
	}
	if err := errors.Join(l.Close(), current.Release()); err != nil {
		t.Fatal(err)
	}
	if !frames[0].MayContain(probes) || !frames[1].MayContain(probes) || frameSearchBytes.Load() != baseline {
		t.Fatal("final drain retained search backing")
	}
}

func TestPreparedBatchRefusalRefundsSummary(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"capacity", ErrCapacity},
		{"fence", ErrUncertain},
		{"shutdown", os.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
			baseline := frameSearchBytes.Load()
			payload, rows := testBatch(t, "private until selected")
			opts, err := l.beginPreparation(nil, int64(len(payload))+frameHeader)
			if err != nil {
				t.Fatal(err)
			}
			batch, prepErr := l.prepareBatch(payload, rows, opts)
			pending := true
			defer func() {
				if pending {
					_ = l.finishPreparation(batch, errors.New("test abandoned preparation"))
				}
			}()
			if prepErr != nil || batch.frame.search == nil || frameSearchBytes.Load() <= baseline {
				t.Fatalf("batch holds no private summary: %v", prepErr)
			}
			closed := make(chan error, 1)
			switch tc.name {
			case "capacity":
				l.offset += MaxTailBytes
			case "fence":
				l.Fence(errors.New("test fence"))
			case "shutdown":
				go func() { closed <- l.Close() }()
				deadline := time.Now().Add(5 * time.Second)
				for {
					l.mu.Lock()
					stopping := l.closed
					l.mu.Unlock()
					if stopping {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("shutdown did not close admission")
					}
					time.Sleep(time.Millisecond)
				}
			}
			pending = false
			if err := l.finishPreparation(batch, prepErr); !errors.Is(err, tc.want) {
				t.Fatalf("append = %v, want %v", err, tc.want)
			}
			if tc.name == "shutdown" {
				if err := await(t, closed); err != nil {
					t.Fatal(err)
				}
			}
			if frameSearchBytes.Load() != baseline || len(l.frames) != 0 {
				t.Fatal("refused batch leaked a summary or published a frame")
			}
		})
	}
}

func TestPreparedPostingLimitFallsBackToOwner(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	if err := l.EnableEventSearch(t.Context()); err != nil {
		t.Fatal(err)
	}
	raw, row := testBatch(t, "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2")
	event, ok := l.projector.Project(row[0].Line)
	if !ok {
		t.Fatal("fixture did not project")
	}
	perRow := len(event.AppendTailPostings(nil, row[0].TS, 0, 0, 0, 0))
	if perRow == 0 {
		t.Fatal("fixture has no postings")
	}
	count := maxPreparedPostings/perRow + 1
	payload := []byte(strings.Repeat(string(raw)+"\n", count))
	rows := slices.Repeat(row, count)
	opts, err := l.beginPreparation(nil, int64(len(payload))+frameHeader)
	if err != nil {
		t.Fatal(err)
	}
	batch, prepErr := l.prepareBatch(payload, rows, opts)
	if batch.options.events || batch.postings != nil {
		err := l.finishPreparation(batch, errors.New("test abandoned preparation"))
		t.Fatalf("preparation exceeded the posting limit: %v", err)
	}
	if err := l.finishPreparation(batch, prepErr); err != nil {
		t.Fatal(err)
	}
	capture := mustCapture(t, l)
	if capture.NextOrdinal() != uint64(count) || capture.FrameCount() != 1 || capture.lease.frames[0].eventCount != count*perRow {
		t.Fatal("owner omitted rows or postings from a dense batch")
	}
}

func TestContendedPreparationKeepsSeekWithoutLargeBitmap(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	var payload []byte
	for i := range maxContendedGramRows + 1 {
		payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":\"row-%03d\"}\n",
			start.Add(time.Duration(i)*time.Millisecond).Format(time.RFC3339Nano), i)
	}
	validated, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	free, err := l.beginPreparation(nil, int64(len(payload))+frameHeader)
	if err != nil {
		t.Fatal(err)
	}
	busy, err := l.beginPreparation(nil, int64(len(payload))+frameHeader)
	if err != nil {
		t.Fatal(err)
	}
	batch, prepErr := l.prepareValidatedBatch(validated, busy)
	uncontended, checkErr := l.prepareValidatedBatch(validated, free)
	defer uncontended.release()
	abandoned := errors.New("test released preparation slot")
	if err := l.finishPreparation(preparedBatch{}, abandoned); !errors.Is(err, abandoned) {
		t.Error(err)
	}
	if err := l.finishPreparation(batch, prepErr); err != nil {
		t.Fatal(err)
	}
	c := mustCapture(t, l)
	contended := c.lease.frames[0].search
	if checkErr != nil || uncontended.frame.search == nil || uncontended.frame.search.filter.BitmapBytes() == 0 ||
		contended == nil || contended.filter.BitmapBytes() != 0 || len(contended.seek.points) == 0 {
		t.Fatalf("expected a verified seek for the contended frame and a bitmap only for the uncontended batch: %v", checkErr)
	}
	var got []store.Row
	last := start.Add(256 * time.Millisecond)
	err = c.ScanLiteral(t.Context(), last, last.Add(time.Nanosecond), "row-256", nil, nil, func(ordinal uint64, row store.Row) error {
		if ordinal != 256 {
			t.Errorf("match ordinal = %d, want 256", ordinal)
		}
		got = append(got, row)
		return nil
	})
	if err != nil || !slices.Equal(got, validated.Rows()[256:257]) {
		t.Fatalf("exact fallback = %v, %v", got, err)
	}
}

func TestValidatedAppendWithRecentRawReader(t *testing.T) {
	const literal = " 雪\t0007 "
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		active     bool
		small      bool
		wantBitmap bool
	}{
		{name: "bulk event writer"},
		{name: "recent reader", active: true},
		{name: "recent reader with small batch", active: true, small: true, wantBitmap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			if err := l.EnableEventSearch(t.Context()); err != nil {
				t.Fatal(err)
			}
			count := 999
			if tc.small {
				count = 3
			}
			var payload []byte
			for i := range count {
				line := strings.Repeat("word ", 20)
				switch i {
				case 0:
					line = "Jan 2 00:00:00 host sshd[42]: Failed password for ana from 192.0.2.10 port 4242 ssh2"
				case count - 1, count - 2:
					line += literal
				}
				if i == count-1 {
					line += "service=api request_id=x"
				}
				stamp := start.Add(time.Duration(i/3) * time.Millisecond)
				payload = fmt.Appendf(payload, "{\"ts\":\"%s\",\"line\":%q}\n", stamp.Format(time.RFC3339Nano), line)
			}
			batch, err := store.DecodeValidatedBatch(payload)
			if err != nil {
				t.Fatal(err)
			}
			if large := len(payload)+frameHeader >= deferredIndexFrameBytes; large == tc.small {
				t.Fatalf("fixture incorrectly classified as large=%t", large)
			}
			if tc.active {
				l.ObserveRawQuery()
			}
			if err := l.AppendValidated(batch); err != nil {
				t.Fatal(err)
			}
			view := mustCapture(t, l)
			if view.FrameCount() != 1 || view.NextOrdinal() != uint64(count) {
				t.Fatalf("published %d frames and %d rows, want one frame containing %d rows", view.FrameCount(), view.NextOrdinal(), count)
			}
			frame := view.lease.frames[0]
			if frame.requests == nil {
				t.Fatal("request locators were not published")
			}
			key := (ingest.RequestFilter{Service: "api", RequestID: "x"}).Key()
			locators := frame.requests.candidates(key)
			hasBitmap := frame.search != nil && frame.search.filter.BitmapBytes() != 0
			if hasBitmap != tc.wantBitmap || frame.eventCount == 0 || len(locators) != 1 || locators[0].ordinal != uint32(count-1) {
				t.Fatalf("bitmap=%t, want %t; event count=%d, request locators=%v",
					hasBitmap, tc.wantBitmap, frame.eventCount, locators)
			}
			want := batch.Rows()[count-2:]
			check := func(view *Capture) {
				t.Helper()
				var got []store.Row
				err := view.ScanLiteral(t.Context(), start, start.Add(time.Second), literal, nil, nil, func(ord uint64, row store.Row) error {
					if ord != uint64(count-2+len(got)) {
						t.Errorf("unexpected matching ordinal %d", ord)
					}
					got = append(got, row)
					return nil
				})
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("exact literal scan = %v, %v; want %v", got, err, want)
				}
			}
			check(view)
			if !tc.wantBitmap {
				if err := view.Release(); err != nil {
					t.Fatal(err)
				}
				closeLog(t, l)
				reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
				check(mustCapture(t, reopened))
			}
		})
	}
}

func TestFrameFingerprintRejectsBackedDataChanges(t *testing.T) {
	payload, _ := testBatch(t, "original")
	wire := replayTestFrame(payload)
	fingerprint := fingerprintFrame([frameHeader]byte(wire), wire[frameHeader:])
	if !fingerprint.matches(wire) {
		t.Fatal("fingerprint did not match original bytes")
	}
	for _, at := range []int{0, frameHeader - 1, frameHeader, len(wire) - 1} {
		changed := slices.Clone(wire)
		changed[at] ^= 1
		if fingerprint.matches(changed) {
			t.Errorf("fingerprint accepted a difference at byte %d", at)
		}
	}
	rewritten := replayTestFrame([]byte(strings.Replace(string(payload), "original", "modified", 1)))
	if fingerprint.matches(rewritten) {
		t.Fatal("fingerprint accepted rewritten checksums and payload")
	}
	if fingerprint.matches(wire[:frameHeader-1]) {
		t.Fatal("fingerprint accepted a short header")
	}
}
