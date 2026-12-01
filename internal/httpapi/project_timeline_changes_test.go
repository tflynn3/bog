package httpapi

import (
	"context"
	"errors"
	"math"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/patterns"
	"bog/internal/store"
)

const patternChangesQuery = projectTimelineChangesPath + "?start=2026-01-02T00:00:00Z&split=2026-01-02T00:01:00Z&end=2026-01-02T00:02:00Z"

func TestPatternChangeWindows(t *testing.T) {
	for _, tc := range []struct {
		name, start, split, end string
		valid                   bool
	}{
		{"offset and fractional carry", "2026-01-02T00:00:00.9Z", "2026-01-02T01:00:01.2+01:00", "2026-01-02T00:00:01.5Z", true},
		{"one nanosecond", "2026-01-02T00:00:00Z", "2026-01-02T00:00:00.000000001Z", "2026-01-02T00:00:00.000000002Z", true},
		{"fractional mismatch", "2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z", "2026-01-02T00:02:00.000000001Z", false},
		{"millennia", "1000-01-01T00:00:00Z", "3000-01-01T00:00:00Z", "5000-01-01T00:00:00Z", true},
		{"millennia mismatch", "1000-01-01T00:00:00Z", "3000-01-01T00:00:00Z", "5000-01-01T00:00:00.000000001Z", false},
		{"zero length", "2026-01-02T00:01:00Z", "2026-01-02T00:01:00Z", "2026-01-02T00:02:00Z", false},
		{"reversed", "2026-01-02T00:00:00Z", "2026-01-02T00:02:00Z", "2026-01-02T00:01:00Z", false},
		{"invalid timezone", "2026-01-02T00:00:00Z", "2026-01-02T00:01:00+00:60", "2026-01-02T00:02:00Z", false},
		{"fraction exceeds precision", "2026-01-02T00:00:00Z", "2026-01-02T00:01:00.0000000001Z", "2026-01-02T00:02:00Z", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			window, err := parsePatternChangeWindow(url.Values{"start": {tc.start}, "split": {tc.split}, "end": {tc.end}})
			if (err == nil) != tc.valid {
				t.Fatalf("valid = %t, window = %+v, err = %v", tc.valid, window, err)
			}
			if err == nil && window.Split.Location() != time.UTC {
				t.Fatalf("received %v, want UTC", window.Split)
			}
		})
	}
}

func TestClassifyPatternChange(t *testing.T) {
	for _, tc := range []struct {
		name               string
		baseline, incident uint64
		want               PatternChangeKind
	}{
		{"new below floor", 0, 4, ""},
		{"new at floor", 0, 5, patternChangeNew},
		{"rising below floor", 1, 4, ""},
		{"rising at floor", 1, 5, patternChangeRising},
		{"rising below ratio", 2, 5, ""},
		{"rising at ratio", 2, 6, patternChangeRising},
		{"no incident matches", 7, 0, ""},
		{"maximum incident at ratio", math.MaxUint64 / 3, math.MaxUint64, patternChangeRising},
		{"maximum incident below ratio", math.MaxUint64/3 + 1, math.MaxUint64, ""},
		{"maximum baseline", math.MaxUint64, 5, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyPatternChange(tc.baseline, tc.incident); got != tc.want {
				t.Errorf("baseline %d incident %d: got %q, want %q", tc.baseline, tc.incident, got, tc.want)
			}
		})
	}
}

func TestPatternChangesRouteValidation(t *testing.T) {
	source := &sharedTimelineTestSource{}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, source, source, source)
	for _, tc := range []struct {
		method, path, account string
		status                int
	}{
		{"GET", projectTimelineChangesPath + "?%zz", "", 401},
		{"GET", projectTimelineChangesPath + "?%zz", "writer", 403},
		{"POST", patternChangesQuery, "reader", 405},
		{"GET", projectTimelineChangesPath + "/", "reader", 404},
		{"GET", "/projects/timeline/%63hanges", "reader", 404},
		{"GET", projectTimelineChangesPath + "?%zz", "reader", 400},
		{"GET", projectTimelineChangesPath + "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:02:00Z", "reader", 400},
		{"GET", patternChangesQuery + "&split=2026-01-02T00:01:00Z", "reader", 400},
		{"GET", patternChangesQuery + "&limit=100", "reader", 400},
		{"GET", projectTimelineChangesPath, "reader", 200},
	} {
		out := httptest.NewRecorder()
		h.ServeHTTP(out, sharedTimelineTestRequest(t.Context(), tc.method, tc.path, tc.account))
		if out.Code != tc.status {
			t.Errorf("%s %s as %s = %d, want %d: %.200s", tc.method, tc.path, tc.account, out.Code, tc.status, out.Body.String())
		}
		if tc.status == 405 && out.Header().Get("Allow") != "GET" {
			t.Errorf("missing GET in Allow: %v", out.Header())
		}
		if tc.status == 200 && (!strings.Contains(out.Body.String(), `action="/projects/timeline/changes"`) ||
			strings.Contains(out.Body.String(), `<article class="pattern-change"`)) {
			t.Error("bare route should serve the form")
		}
	}
	if source.opens.Load() != 0 {
		t.Fatal("unsubmitted or invalid queries opened a capture")
	}
	assertSharedTimelineDrained(t, h, source)
}

type changesTestSource struct {
	sharedTimelineTestSource
	deltas  int
	partial bool
	reverse bool
}

type changesTestCapture struct {
	TimelineWatchCapture
	source *changesTestSource
}

func (s *changesTestSource) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (TimelineWatchCapture, error) {
	capture, err := s.sharedTimelineTestSource.OpenTimelineWatch(ctx, work)
	if err != nil {
		return nil, err
	}
	return changesTestCapture{capture, s}, nil
}

func (c changesTestCapture) Delta(ctx context.Context, filter PageFilter, from, through, limit uint64, work *store.QueryWork, visit func(TimelineWatchRow) error) (uint64, error) {
	c.source.deltas++
	if from != 0 || through != c.NextOrdinal() || limit != through || through == 0 {
		return 0, errors.New("comparison did not request the full nonempty prefix")
	}
	if c.source.reverse {
		for i := through; i > 0; i-- {
			if _, err := c.TimelineWatchCapture.Delta(ctx, filter, i-1, through, 1, work, visit); err != nil {
				return from, err
			}
		}
		return through, nil
	}
	next, err := c.TimelineWatchCapture.Delta(ctx, filter, from, through, limit, work, visit)
	if err == nil && c.source.partial {
		next--
	}
	return next, err
}

type changesTestEvidence struct {
	t       *testing.T
	sources map[string]*changesTestSource
	seen    []uint64
}

func (e *changesTestEvidence) Record(_ patterns.ShapeKey, id string, row TimelineWatchRow, capture TimelineWatchCapture, work *store.QueryWork, memory store.QueryMemory) error {
	if e.sources[id].pinned() != 1 || capture.NextOrdinal() != uint64(len(e.sources[id].rows)) {
		e.t.Fatal("evidence did not receive the live originating capture")
	}
	if err := work.Charge(1); err != nil {
		return err
	}
	if err := memory.ReserveQueryBytes(32); err != nil {
		return err
	}
	e.seen = append(e.seen, row.Position.Ordinal)
	return nil
}

func (e *changesTestEvidence) Prepare(results []*PatternChange, work *store.QueryWork, memory store.QueryMemory) error {
	for _, source := range e.sources {
		if source.pinned() != 0 {
			e.t.Fatal("evidence preparation still holds a capture")
		}
	}
	if len(results) != 2 || results[0].Kind != patternChangeNew || results[1].Kind != patternChangeRising {
		e.t.Fatalf("expected ordered qualifying results, got %v", results)
	}
	projects := results[0].Projects
	if len(projects) != 2 || projects[0].ID != "a" || projects[1].ID != "b" ||
		projects[0].First.Ordinal != 3 || projects[1].First.Ordinal != 0 {
		e.t.Fatalf("expected timestamp ties ordered by project and first ordinals, got %+v", projects)
	}
	rising := results[1]
	if rising.Baseline != 2 || rising.Incident != 6 || len(rising.Projects) != 2 ||
		rising.Projects[0].ID != "a" || rising.Projects[1].ID != "b" || !rising.Projects[1].First.Time.IsZero() {
		e.t.Fatalf("expected baseline-only project after the first sightings, got %+v", rising)
	}
	if err := memory.ReserveQueryBytes(128); err != nil {
		return err
	}
	projects[0].Evidence = &PatternChangeProjectEvidence{Example: TimelineWatchRow{Position: projects[0].First, Line: "example"}}
	return work.Charge(1)
}

func TestPatternChangesMergeAndEvidence(t *testing.T) {
	a, b, hidden := &changesTestSource{reverse: true}, &changesTestSource{}, &changesTestSource{}
	a.append(120, "evict cache id=outside")
	a.append(-1, "evict cache id=outside")
	a.append(80, "evict cache id=later")
	a.append(60, "evict cache id=first")
	a.append(60, "evict cache id=tie")
	b.append(60, "evict cache id=one")
	b.append(61, "evict cache id=two")
	b.append(0, "retry fetch id=baseline")
	b.append(59, "retry fetch id=baseline")
	for range 6 {
		a.append(70, "retry fetch id=duplicate")
		hidden.append(0, "evict cache id=secret")
	}
	for range 4 {
		a.append(89, "low volume")
	}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	fixture := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, hidden)
	var created []*changesTestEvidence
	h := NewProjectHandlerWithPatternChangeEvidence(fixture.policy, fixture.accounts, fixture.projects, nil,
		fixture.timeline.resources, 1<<20, 1<<20, nil, func(_ context.Context, window PatternChangeWindow, _ *store.QueryWork, _ store.QueryMemory) (PatternChangeEvidence, error) {
			if !window.Split.Equal(watchTestStart.Add(time.Minute)) {
				t.Fatalf("evidence received incorrect window %+v", window)
			}
			evidence := &changesTestEvidence{t: t, sources: map[string]*changesTestSource{"a": a, "b": b}}
			created = append(created, evidence)
			return evidence, nil
		}).(*projectHandler)
	for range 2 {
		out := sharedTimelineTestGet(t, h, patternChangesQuery, "reader")
		body := out.Body.String()
		if out.Code != 200 || strings.Count(body, `class="pattern-change"`) != 2 ||
			!strings.Contains(body, `<dt>Baseline</dt><dd>0</dd>`) || !strings.Contains(body, `<dt>Incident</dt><dd>5</dd>`) ||
			!strings.Contains(body, `First seen in <strong>a</strong> at <time datetime="2026-01-02T00:01:00Z">2026-01-02T00:01:00Z</time>`) ||
			!strings.Contains(body, `First seen in <strong>a</strong> at <time datetime="2026-01-02T00:01:10Z">2026-01-02T00:01:10Z</time>`) ||
			strings.Contains(body, "low volume") || strings.Contains(body, "example") || strings.Contains(body, `data-project="c"`) {
			t.Fatalf("comparison = %d %s", out.Code, body)
		}
		assertSharedTimelineDrained(t, h, &a.sharedTimelineTestSource, &b.sharedTimelineTestSource, &hidden.sharedTimelineTestSource)
	}
	if len(created) != 2 || created[0] == created[1] ||
		!slices.Equal(created[0].seen, []uint64{14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 0}) ||
		!slices.Equal(created[0].seen, created[1].seen) || hidden.opens.Load() != 0 {
		t.Fatalf("unexpected evidence lifecycle: %+v", created)
	}
}

func TestPatternChangesCapacityAndRelease(t *testing.T) {
	for _, tc := range []struct {
		name              string
		memory, scan      uint64
		captures, maxHTML int
		work              uint64
		empty, partial    bool
		closeErr          error
		status            int
		body              string
	}{
		{"empty prefix", 1 << 20, 0, 1, 1 << 20, 1 << 20, true, false, nil, 200, ""},
		{"work", 1 << 20, 1024, 1, 1 << 20, 3, false, false, nil, 503, "query work budget exhausted\n"},
		{"capture pool", 1 << 20, 1024, 0, 1 << 20, 1 << 20, false, false, nil, 503, "query capture capacity exhausted\n"},
		{"scan pool", 1 << 20, 1023, 1, 1 << 20, 1 << 20, false, false, nil, 503, "query scan capacity exhausted\n"},
		{"aggregate memory", 1024, 1024, 1, 1 << 20, 1 << 20, false, false, nil, 503, "query response capacity exhausted\n"},
		{"HTML limit", 1 << 20, 1024, 1, 2048, 1 << 20, false, false, nil, 503, "query response capacity exhausted\n"},
		{"partial prefix", 1 << 20, 1024, 1, 1 << 20, 1 << 20, false, true, nil, 500, "query failed\n"},
		{"close", 1 << 20, 1024, 1, 1 << 20, 1 << 20, false, false, errors.New("close failed"), 500, "query failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, empty := &changesTestSource{partial: tc.partial}, &changesTestSource{}
			a.closeErr = tc.closeErr
			if !tc.empty {
				for range 5 {
					a.append(60, "new shape")
				}
			}
			limits := QueryResourceLimits{ResponseBytes: tc.memory, ScanBytes: tc.scan, Captures: uint64(tc.captures)}
			h := newSharedTimelineTestHandler(t, limits, tc.maxHTML, tc.work, a, empty, empty)
			out := sharedTimelineTestGet(t, h, patternChangesQuery, "reader")
			if out.Code != tc.status || tc.body != "" && out.Body.String() != tc.body {
				t.Fatalf("status = %d, body = %q", out.Code, out.Body.String())
			}
			if empty.deltas != 0 || tc.empty && (a.deltas != 0 || !strings.Contains(out.Body.String(), "No new or rising patterns")) {
				t.Fatal("empty capture should not call Delta")
			}
			assertSharedTimelineDrained(t, h, &a.sharedTimelineTestSource, &empty.sharedTimelineTestSource)
		})
	}
}

func TestPatternChangesShareAdmissionUntilCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, empty := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
		a.append(60, "incident match")
		a.deltaGate = make(chan struct{})
		limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
		h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, empty, empty)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			out := httptest.NewRecorder()
			h.ServeHTTP(out, sharedTimelineTestRequest(ctx, "GET", patternChangesQuery, "reader"))
			first <- out
		}()
		<-a.deltaGate
		busy := sharedTimelineTestGet(t, h, patternChangesQuery, "reader")
		if busy.Code != 503 || busy.Body.String() != "query capacity exhausted\n" {
			t.Errorf("occupied slot: %d %s", busy.Code, busy.Body.String())
		}
		bare := sharedTimelineTestGet(t, h, projectTimelineChangesPath, "reader")
		if bare.Code != 200 {
			t.Errorf("bare form: %d %s", bare.Code, bare.Body.String())
		}
		cancel()
		if out := <-first; out.Code != 408 || out.Body.String() != "request cancelled\n" {
			t.Errorf("cancelled comparison: %d %s", out.Code, out.Body.String())
		}
		assertSharedTimelineDrained(t, h, a, empty)
	})
}

func TestPatternChangesAdmitAllProjectsBeforeCapture(t *testing.T) {
	a, b := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, b)
	first, busy := &searchTestGate{}, &searchTestGate{inFlight: 1}
	setSearchTestGate(h, "a", first)
	setSearchTestGate(h, "b", busy)
	assertProjectSearchRefusal(t, sharedTimelineTestGet(t, h, patternChangesQuery, "reader"))
	if first.inFlight != 0 || busy.refused != 1 || a.opens.Load() != 0 || b.opens.Load() != 0 {
		t.Fatal("refused comparison opened a capture or left a project admission held")
	}
	assertSharedTimelineDrained(t, h, a, b)
}
