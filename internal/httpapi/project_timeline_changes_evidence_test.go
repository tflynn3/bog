package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/patterns"
	"bog/internal/store"
)

type evidenceTestSource struct {
	sharedTimelineTestSource
	scratch uint64
}

func (s *evidenceTestSource) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (TimelineWatchCapture, error) {
	capture, err := s.sharedTimelineTestSource.OpenTimelineWatch(ctx, work)
	if err != nil {
		return nil, err
	}
	return evidenceTestCapture{capture, s.scratch}, nil
}

type evidenceTestCapture struct {
	TimelineWatchCapture
	scratch uint64
}

func (c evidenceTestCapture) ProjectPatternChangeRow(row TimelineWatchRow, _ *store.QueryWork, memory store.QueryMemory, visit func(ingest.OCSFEvent) error) error {
	if err := memory.ReserveQueryBytes(c.scratch); err != nil {
		return err
	}
	defer memory.ReleaseQueryBytes(c.scratch)
	event, _ := ingest.ProjectEvent(row.Line)
	return visit(event)
}

func TestPatternChangeEvidenceCandidateReplacement(t *testing.T) {
	const firstLine = `192.0.2.4 - - [02/Jan/2026:00:01:20 +0000] "GET /checkout/first HTTP/1.1" 502 10`
	const lateLine = `192.0.2.8 - - [02/Jan/2026:00:01:40 +0000] "GET /checkout/late HTTP/1.1" 503 20`
	const tieLine = `192.0.2.6 - - [02/Jan/2026:00:01:20 +0000] "GET /checkout/tie HTTP/1.1" 504 30`
	budget := queryByteBudget{limit: 1 << 20, err: ErrQueryResponseCapacityExhausted}
	memory := queryReservation{budget: &budget}
	defer memory.release()
	work := store.NewQueryWork(t.Context(), 1<<20)
	collector, err := NewPatternChangeExamples(t.Context(), PatternChangeWindow{}, work, &memory)
	if err != nil {
		t.Fatal(err)
	}
	examples := collector.(*patternChangeExamples)
	capture := evidenceTestCapture{scratch: 64}
	key, err := patterns.IdentifyShape(firstLine, work)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 1, 2, 0, 1, 20, 0, time.UTC)
	earliest := TimelineWatchRow{Position: TimelineWatchPosition{Time: start, Ordinal: 4}, Line: firstLine}
	for _, row := range []TimelineWatchRow{
		{Position: TimelineWatchPosition{Time: start.Add(time.Second), Ordinal: 1}, Line: lateLine},
		{Position: TimelineWatchPosition{Time: start, Ordinal: 8}, Line: tieLine},
		earliest,
		{Position: TimelineWatchPosition{Time: start, Ordinal: 6}, Line: tieLine},
	} {
		if err := collector.Record(key, "edge", row, capture, work, &memory); err != nil {
			t.Fatal(err)
		}
	}
	candidate := examples.candidates[patternChangeEvidenceKey{key, "edge"}]
	if len(examples.candidates) != 1 || candidate == nil || candidate.TimelineWatchRow != earliest ||
		candidate.Event.Path != "/checkout/first" || candidate.Event.Code != 502 || candidate.Event.SourceIP != "192.0.2.4" {
		t.Fatalf("wrong candidate: %+v", candidate)
	}
	if want := uint64(256+patternChangeCandidateEntryBytes) + candidate.bytes; memory.bytes != want {
		t.Fatalf("candidate reservation = %d, want %d", memory.bytes, want)
	}

	// A refusal while an earlier replacement is being copied preserves the
	// previous example and returns the projector's temporary reservation.
	budget.limit = memory.bytes + capture.scratch
	earlier := earliest
	earlier.Position.Ordinal--
	if err := collector.Record(key, "edge", earlier, capture, work, &memory); !errors.Is(err, ErrQueryResponseCapacityExhausted) {
		t.Fatalf("replacement error = %v", err)
	}
	if examples.candidates[patternChangeEvidenceKey{key, "edge"}] != candidate || memory.bytes != budget.limit-capture.scratch {
		t.Fatal("a refused replacement changed the candidate or left scratch charged")
	}
	budget.limit = 1 << 20
	if err := collector.Record(key, "unqualified", earliest, capture, work, &memory); err != nil {
		t.Fatal(err)
	}
	change := &PatternChange{Shape: key, Projects: []PatternChangeProject{
		{ID: "edge", Incident: 5, First: earliest.Position},
		{ID: "baseline-only", Baseline: 1},
	}}
	if err := collector.Prepare([]*PatternChange{change}, work, &memory); err != nil {
		t.Fatal(err)
	}
	finding := examples.findings[0]
	if finding.PatternChange != change || len(finding.Examples) != 1 || finding.Examples[0] != candidate ||
		examples.candidates != nil || memory.bytes != 256+64+16+candidate.bytes {
		t.Fatalf("wrong prepared evidence or reservation: %+v, %d bytes", finding, memory.bytes)
	}
}

func TestPatternChangeEvidenceAdmissionAndCleanup(t *testing.T) {
	a, b, private := &evidenceTestSource{scratch: 64}, &evidenceTestSource{scratch: 1 << 20}, &evidenceTestSource{}
	for range 5 {
		a.append(60, "queue stalled job=public")
	}
	b.append(61, "queue stalled job=second-project")
	private.append(60, "queue stalled job=private")
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, private)
	h.patternChangeEvidence = NewPatternChangeExamples
	for _, tc := range []struct {
		user string
		code int
	}{{"", http.StatusUnauthorized}, {"writer", http.StatusForbidden}} {
		out := sharedTimelineTestGet(t, h, patternChangesQuery, tc.user)
		if out.Code != tc.code || a.opens.Load() != 0 || b.opens.Load() != 0 || private.opens.Load() != 0 {
			t.Fatalf("account %q opened evidence or got status %d", tc.user, out.Code)
		}
	}
	out := sharedTimelineTestGet(t, h, patternChangesQuery, "reader")
	if out.Code != http.StatusServiceUnavailable || out.Body.String() != "query response capacity exhausted\n" {
		t.Fatalf("refused comparison = %d %q", out.Code, out.Body.String())
	}
	assertSharedTimelineDrained(t, h, &a.sharedTimelineTestSource, &b.sharedTimelineTestSource, &private.sharedTimelineTestSource)
	b.scratch = 64
	out = sharedTimelineTestGet(t, h, patternChangesQuery, "reader")
	body := out.Body.String()
	if out.Code != http.StatusOK || !strings.Contains(body, "queue stalled job=public") ||
		!strings.Contains(body, "No OCSF projection") || strings.Contains(body, "job=private") || private.opens.Load() != 0 {
		t.Fatalf("reader comparison = %d %s", out.Code, body)
	}
	assertSharedTimelineDrained(t, h, &a.sharedTimelineTestSource, &b.sharedTimelineTestSource, &private.sharedTimelineTestSource)
}
