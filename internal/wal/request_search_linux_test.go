package wal

import (
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestWALRequestSearchPublicationAndRetarget(t *testing.T) {
	baseline, entries := requestFrameCount.Load(), requestEntryCount.Load()
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	appendSearchLine(t, l, "request_id=x")
	before := mustCapture(t, l)
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	key := filter.Key()
	if before.lease.frames[0].requests != emptyRequestFrame {
		t.Fatal("complete frame without a pair must prune")
	}
	const line = "service=api request_id=x"
	appendSearchLine(t, l, line)
	committed := mustCapture(t, l)
	if before.FrameCount() != 1 || len(committed.lease.frames[1].requests.candidates(key)) != 1 {
		t.Fatal("committed candidate missing or published to preceding capture")
	}
	cutoff, ok := committed.Cutoff(1)
	if !ok {
		t.Fatal("first frame boundary missing")
	}
	authority := Authority{Generation: strings.Repeat("a", 64), CoveredOffset: cutoff, NextOrdinal: 1,
		CommittedEnd: committed.CommittedEnd(), CommittedOrdinal: committed.NextOrdinal()}
	replacement := l.BeginReplacement()
	retired, err := replacement.Select(t.Context(), authority, "")
	replacement.Close()
	if err != nil {
		t.Fatal(err)
	}
	current := mustCapture(t, l)
	for _, capture := range []*Capture{committed, current} {
		hits := 0
		var timing RequestScanTiming
		err := capture.ScanRequests(t.Context(), time.Time{}, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
			filter, key, store.NewQueryWork(t.Context(), 1<<20), RequestScanOptions{Timing: &timing},
			func(ord uint64, row store.Row) error {
				if ord == 1 && row.Line == line && filter.Matches(row.Line) {
					hits++
				}
				return nil
			})
		if err != nil || hits != 1 {
			t.Fatalf("captured suffix = %d hits, %v", hits, err)
		}
		if timing.Uncovered != 0 || timing.Read <= 0 || timing.Decode <= 0 {
			t.Fatalf("indexed scan timing = %+v", timing)
		}
	}
	if got := requestFrameCount.Load(); got != baseline+1 {
		t.Fatalf("retarget did not share immutable metadata: count = %d", got)
	}
	for _, capture := range []*Capture{before, committed, current} {
		if err := capture.Release(); err != nil {
			t.Fatal(err)
		}
	}
	waitCaptureTest(t, retired.Drained)
	closeLog(t, l)
	if got := requestFrameCount.Load(); got != baseline {
		t.Fatalf("drained WAL left %d frame summaries charged", got-baseline)
	}
	if got := requestEntryCount.Load(); got != entries {
		t.Fatalf("drained WAL left %d locator slots charged", got-entries)
	}
}

func TestWALRequestSearchBudgetFallback(t *testing.T) {
	var pressure frameSearch
	defer pressure.release()
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	raw := []byte(`{"ts":"2026-01-01T00:00:00Z","line":"service=api request_id=x"}`)
	builder := newRequestFrameBuilder(raw)
	if !builder.add(0, store.Row{TS: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Line: "service=api request_id=x"}) {
		t.Fatal("simple pair did not fit")
	}
	for requestFrameCount.Load() < requestFrameLimit {
		index := builder.publish()
		if index == nil {
			t.Fatal("request metadata limit reached too soon")
		}
		pressure.attachRequest(index)
	}
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	appendSearchLine(t, l, "ordinary log")
	appendSearchLine(t, l, "service=api request_id=x")
	c := mustCapture(t, l)
	if c.lease.frames[0].requests != emptyRequestFrame || c.lease.frames[1].requests != nil {
		t.Fatal("frame budget did not preserve empty coverage and use fallback")
	}
	var hits int
	var timing RequestScanTiming
	err := c.ScanRequests(t.Context(), time.Time{}, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
		filter, filter.Key(), nil, RequestScanOptions{Timing: &timing},
		func(ordinal uint64, row store.Row) error {
			hits++
			if ordinal != 1 || row.Line != "service=api request_id=x" {
				t.Fatalf("fallback visited %d: %v", ordinal, row)
			}
			return nil
		})
	if err != nil || hits != 1 {
		t.Fatalf("fallback hits = %d, %v", hits, err)
	}
	if timing.Uncovered <= 0 || timing.Read != 0 || timing.Decode != 0 {
		t.Fatalf("fallback scan timing = %+v", timing)
	}
}

func TestWALRequestFrameCoverageAtLocatorLimit(t *testing.T) {
	for _, count := range []int{requestEntriesPerFrame, requestEntriesPerFrame + 1} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
			const line = "service=api request_id=x"
			payload := []byte(strings.Repeat(`{"ts":"2026-01-02T00:00:00Z","line":"`+line+`"}`+"\n", count))
			before := requestEntryCount.Load()
			batch, err := store.DecodeValidatedBatch(payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := l.AppendValidated(batch); err != nil {
				t.Fatal(err)
			}
			c := mustCapture(t, l)
			index := c.lease.frames[0].requests
			covered := index != nil
			if covered != (count == requestEntriesPerFrame) {
				t.Fatalf("index coverage = %t for %d rows", covered, count)
			}
			if !covered && requestEntryCount.Load() != before {
				t.Fatal("uncovered frame charged the locator budget")
			}
			ts := batch.Rows()[0].TS
			filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
			var hits int
			err = c.ScanRequests(t.Context(), ts, ts.Add(time.Second), filter, filter.Key(), nil, RequestScanOptions{},
				func(ordinal uint64, row store.Row) error {
					if ordinal != uint64(hits) || row.TS != ts || row.Line != line {
						t.Fatalf("row %d at %d = %+v", hits, ordinal, row)
					}
					hits++
					return nil
				})
			if err != nil || hits != count {
				t.Fatalf("scanned %d/%d hits: %v", hits, count, err)
			}
		})
	}
}

func TestWALRequestFrameUnderEntryPressure(t *testing.T) {
	baseline := requestEntryCount.Load()
	pressure := requestEntryLimit - baseline - 1
	requestEntryCount.Add(pressure)
	t.Cleanup(func() { requestEntryCount.Add(-pressure) })
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	const stamp = "2026-01-02T00:00:00Z"
	const record = `{"ts":"` + stamp + `","line":"service=api request_id=x"}` + "\n"
	batch, err := store.DecodeValidatedBatch([]byte(record + record))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	c := mustCapture(t, l)
	if c.lease.frames[0].requests != nil || requestEntryCount.Load() != baseline+pressure {
		t.Fatal("partially covered frame published request locators")
	}
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	ts := batch.Rows()[0].TS
	var got []uint64
	err = c.ScanRequests(t.Context(), ts, ts.Add(time.Second), filter, filter.Key(), nil, RequestScanOptions{},
		func(ord uint64, _ store.Row) error { got = append(got, ord); return nil })
	if err != nil || !slices.Equal(got, []uint64{0, 1}) {
		t.Fatalf("under locator pressure found %v, %v", got, err)
	}
}

func TestWALRequestLocatorsValidateAndRecover(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	// This frame enters bulk index preparation, with offsets that must
	// still address the exact NDJSON records through recovery.
	payload := []byte(strings.Repeat(" ", 36<<10) + "\r\n" +
		"{\"line\":\"service=other request_id=x\",\"ts\":\"2025-01-01T00:00:01Z\"}\r\n\r\n" +
		" {\"ts\":\"2025-01-01T00:00:00Z\", \"line\":\"service=api request_id=x\\u0020café\"} \r\n" +
		"{\"ts\":\"2025-01-01T00:00:00Z\",\"line\":\"service=api request_id=x second\"}")
	batch, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	key := filter.Key()
	start, end := batch.Rows()[1].TS, batch.Rows()[0].TS
	check := func(c *Capture) requestLocator {
		t.Helper()
		locs := c.lease.frames[0].requests.candidates(key)
		if len(locs) < 2 || locs[0].ordinal != 1 || locs[1].key != key || locs[1].ordinal != 2 ||
			len(locs) > 2 && locs[2].key == key {
			t.Fatalf("request locators = %+v", locs)
		}
		var hits []store.Row
		err := c.ScanRequests(t.Context(), start, end, filter, key, store.NewQueryWork(t.Context(), 512), RequestScanOptions{},
			func(ordinal uint64, row store.Row) error {
				if ordinal != uint64(len(hits)+1) {
					t.Fatalf("ordinal = %d, want %d", ordinal, len(hits)+1)
				}
				hits = append(hits, row)
				return nil
			})
		if err != nil || !slices.Equal(hits, batch.Rows()[1:]) {
			t.Fatalf("hits = %+v, %v", hits, err)
		}
		return locs[0]
	}
	c := mustCapture(t, l)
	before := check(c)
	if err := c.Release(); err != nil {
		t.Fatal(err)
	}
	closeLog(t, l)
	l = openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	c = mustCapture(t, l)
	if after := check(c); after != before {
		t.Fatalf("recovered locator = %v, want %v", after, before)
	}
	if err := c.ScanRequests(t.Context(), start, end, ingest.RequestFilter{Service: "incorrect", RequestID: "x"}, key, nil, RequestScanOptions{},
		func(uint64, store.Row) error { t.Fatal("candidate without exact predicates"); return nil }); err != nil {
		t.Fatal(err)
	}
	offset := c.lease.frames[0].Start + frameHeader + int64(before.offset)
	if n, err := l.f.(*os.File).WriteAt([]byte("!"), offset); n != 1 || err != nil {
		t.Fatalf("alter candidate: %d, %v", n, err)
	}
	if err := c.ScanRequests(t.Context(), start, end, filter, key, nil, RequestScanOptions{},
		func(uint64, store.Row) error {
			t.Fatal("returned corrupt request row")
			return nil
		}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("changed request row error = %v", err)
	}
}

func TestWALRequestLocatorBoundsWithUnorderedTimestamps(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	const fields = "service=api request_id=x "
	ts := time.Date(2500, 1, 1, 0, 0, 0, 1, time.UTC)
	oversized := fields + strings.Repeat("a", 2048)
	var payload []byte
	for _, row := range []store.Row{
		{TS: ts.Add(10 * time.Nanosecond), Line: oversized},
		{TS: ts.Add(time.Nanosecond), Line: oversized},
		{TS: ts, Line: fields + "first"},
		{TS: ts, Line: oversized},
		{TS: ts.Add(-time.Nanosecond), Line: oversized},
	} {
		payload = fmt.Appendf(payload, "{\"ts\":%q,\"line\":%q}\n", row.TS.Format(time.RFC3339Nano), row.Line)
	}
	batch, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	c := mustCapture(t, l)
	ctx := t.Context()
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	for _, tc := range []struct {
		name           string
		end, firstRead time.Time
	}{
		{"exclusive end", ts.Add(time.Nanosecond), ts},
		{"cutoff from retained history", ts.Add(time.Second), ts.Add(10 * time.Nanosecond)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cutoff := tc.end
			var calls int
			opts := RequestScanOptions{
				BeforeFirstIndexedRead: func(candidate time.Time) error {
					calls++
					if !candidate.Equal(tc.firstRead) {
						t.Fatalf("first candidate time = %v, want %v", candidate, tc.firstRead)
					}
					cutoff = ts.Add(time.Nanosecond)
					return nil
				},
				CanWin: func(candidate time.Time, _ uint64) bool {
					return candidate.Before(cutoff)
				},
			}
			var hits []uint64
			err := c.ScanRequests(ctx, ts, tc.end, filter, filter.Key(), store.NewQueryWork(ctx, 512), opts,
				func(ordinal uint64, row store.Row) error {
					if row != (store.Row{TS: ts, Line: fields + "first"}) {
						t.Fatalf("winning row = %v", row)
					}
					hits = append(hits, ordinal)
					cutoff = row.TS // Higher ordinals at this timestamp lose.
					return nil
				})
			if err != nil || !slices.Equal(hits, []uint64{2}) || calls != 1 {
				t.Fatalf("hits = %v, first read callbacks = %d, err = %v", hits, calls, err)
			}
		})
	}
}

func TestWALReplacementPublishesAfterDurableSelection(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	appendSearchLine(t, l, "service=api request_id=x")
	held := mustCapture(t, l)
	point := Authority{Generation: strings.Repeat("a", 64), CoveredOffset: held.CommittedEnd(),
		NextOrdinal: held.NextOrdinal(), CommittedEnd: held.CommittedEnd(), CommittedOrdinal: held.NextOrdinal()}
	prepare := func() error {
		if _, err := l.ReadAuthority(); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("authority selected before pin preparation: %v", err)
		}
		c, err := l.Capture(t.Context())
		if err != nil {
			return err
		}
		if c.Identity() != held.Identity() || c.NextOrdinal() != point.NextOrdinal {
			t.Error("preparation did not expose the committed predecessor")
		}
		return c.Release()
	}
	refused := errors.New("pin unavailable")
	tail, err := func() (RetiredTail, error) {
		r := l.BeginReplacement()
		defer r.Close()
		return r.SelectWithPublication(t.Context(), point, "", func() error {
			return errors.Join(prepare(), refused)
		}, func() { t.Error("refused successor was published") })
	}()
	if tail.Drained != nil || !errors.Is(err, refused) || errors.Is(err, ErrUncertain) {
		t.Fatalf("refusing pin = %+v, %v", tail, err)
	}
	published := false
	tail, err = func() (RetiredTail, error) {
		r := l.BeginReplacement()
		defer r.Close()
		return r.SelectWithPublication(t.Context(), point, "", prepare, func() {
			authority, err := l.ReadAuthority()
			if err != nil || authority.Generation != point.Generation {
				t.Errorf("publication before durable selection: %+v, %v", authority, err)
			}
			c, err := l.Capture(t.Context())
			if err != nil {
				t.Error(err)
				return
			}
			if c.Identity() != held.Identity() {
				t.Error("tail swapped before publication hook")
			}
			if err := c.Release(); err != nil {
				t.Error(err)
			}
			published = true
		})
	}()
	if err != nil || tail.Drained == nil || !published {
		t.Fatalf("replacement = %+v, %v, published=%t", tail, err, published)
	}
	current := mustCapture(t, l)
	if current.Identity() == held.Identity() || current.FrameCount() != 0 || current.NextOrdinal() != held.NextOrdinal() {
		t.Fatal("selection did not publish its corresponding tail")
	}
	select {
	case <-tail.Drained:
		t.Fatal("predecessor drained while a capture was held")
	default:
	}
	if err := held.Release(); err != nil {
		t.Fatal(err)
	}
	waitCaptureTest(t, tail.Drained)
}

func BenchmarkRequestSearchFrame(b *testing.B) {
	for _, coverage := range []string{"indexed", "locator limit exceeded"} {
		b.Run(coverage, func(b *testing.B) {
			stamp := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			var payload []byte
			for i := range 1000 {
				line := "ordinary log"
				switch {
				case i == 995:
					line = "service=api request_id=witness"
				case coverage != "indexed" && i <= requestEntriesPerFrame:
					line = "service=aux request_id=other"
				}
				payload = fmt.Appendf(payload, "{\"ts\":\"2025-01-01T00:00:00Z\",\"line\":%q}\n", line)
			}
			batch, err := store.DecodeValidatedBatch(payload)
			if err != nil {
				b.Fatal(err)
			}
			l, err := OpenRuntime(b.TempDir(), recoverOrdinarySearchTest)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := l.Close(); err != nil {
					b.Error(err)
				}
			})
			if err := l.AppendValidated(batch); err != nil {
				b.Fatal(err)
			}
			c, err := l.Capture(b.Context())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := c.Release(); err != nil {
					b.Error(err)
				}
			})
			if (c.lease.frames[0].requests != nil) != (coverage == "indexed") {
				b.Fatal("unexpected request coverage")
			}
			end := stamp.Add(time.Second)
			filter := ingest.RequestFilter{Service: "api", RequestID: "witness"}
			key := filter.Key()
			b.ReportAllocs()
			for b.Loop() {
				var hits int
				err := c.ScanRequests(b.Context(), stamp, end, filter, key, store.NewQueryWork(b.Context(), 1<<20), RequestScanOptions{},
					func(_ uint64, _ store.Row) error { hits++; return nil })
				if err != nil || hits != 1 {
					b.Fatalf("hits = %d, %v", hits, err)
				}
			}
		})
	}
}

func TestRequestBuilderChecksumsOnlyCompleteCoverage(t *testing.T) {
	payload := []byte("{\"ts\":\"2026-01-01T00:00:00Z\",\"line\":\"service=api request_id=x request_id=y\"}\n")
	row := store.Row{TS: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Line: "service=api request_id=x request_id=y"}
	builder := newRequestFrameBuilder(payload)
	if !builder.add(0, row) || builder.count == 0 {
		t.Fatal("expected complete locator coverage")
	}
	for _, loc := range builder.entries[:builder.count] {
		if loc.check != 0 {
			t.Fatal("checksum calculated before coverage was established")
		}
	}
	index := builder.publish()
	if index == nil || index == emptyRequestFrame {
		t.Fatal("missing locator index")
	}
	defer index.release()
	for _, loc := range index.entries {
		if want := crc32.Checksum(payload[loc.offset:loc.offset+loc.size], table); loc.check != want {
			t.Fatalf("checksum = %x, want %x", loc.check, want)
		}
	}
	limited := newRequestFrameBuilder(payload)
	limited.limit = 0
	if limited.add(0, row) {
		t.Fatal("expected incomplete coverage at capacity")
	}
}
