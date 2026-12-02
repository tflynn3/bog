package wal

import (
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestWALRequestSearchPublicationAndRetarget(t *testing.T) {
	baseline := requestFrameCount.Load()
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	appendSearchLine(t, l, "request_id=x")
	before := mustCapture(t, l)
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	key := filter.Key()
	if before.lease.frames[0].MayContainRequest(key) {
		t.Fatal("complete frame without a pair must prune")
	}
	const line = "service=api request_id=x"
	appendSearchLine(t, l, line)
	committed := mustCapture(t, l)
	if before.FrameCount() != 1 || !committed.lease.frames[1].MayContainRequest(key) {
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
		err := capture.Scan(time.Time{}, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), func(f Frame) (bool, error) {
			return f.MayContainRequest(key), nil
		}, func(ord uint64, row store.Row) error {
			if ord == 1 && row.Line == line && filter.Matches(row.Line) {
				hits++
			}
			return nil
		})
		if err != nil || hits != 1 {
			t.Fatalf("captured suffix = %d hits, %v", hits, err)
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
}

func TestWALRequestSearchBudgetFallback(t *testing.T) {
	var pressure frameSearch
	defer pressure.release()
	filter := ingest.RequestFilter{Service: "api", RequestID: "x"}
	var mask requestFrameMask
	if !mask.add("service=api request_id=x") {
		t.Fatal("simple pair did not fit")
	}
	for requestFrameCount.Load() < requestFrameLimit {
		index := mask.publish()
		if index == nil {
			t.Fatal("request metadata limit reached too soon")
		}
		pressure.attachRequest(index)
	}
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	appendSearchLine(t, l, "ordinary log")
	appendSearchLine(t, l, "service=api request_id=x")
	c := mustCapture(t, l)
	if c.lease.frames[0].MayContainRequest(filter.Key()) || c.lease.frames[1].requests != nil ||
		!c.lease.frames[1].MayContainRequest(filter.Key()) {
		t.Fatal("frame budget did not preserve empty coverage and use fallback")
	}
}
