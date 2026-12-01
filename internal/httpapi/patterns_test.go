package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"bog/internal/patterns"
	"bog/internal/store"
)

type patternFixture struct {
	PageSource
	learner *patterns.Learner
	rows    []store.Row
	active  atomic.Int32
}

func (f *patternFixture) PatternModel() *patterns.Model { return f.learner.Model() }
func (f *patternFixture) PatternLag() uint64            { return f.learner.Lag() }
func (f *patternFixture) OpenPatternRows(context.Context, *store.QueryWork) (PatternRows, error) {
	f.active.Add(1)
	return &patternFixtureCapture{f}, nil
}

type patternFixtureCapture struct{ *patternFixture }

func (c *patternFixtureCapture) NextOrdinal() uint64 { return uint64(len(c.rows)) }
func (*patternFixtureCapture) ScanBytes() uint64     { return 4096 }
func (c *patternFixtureCapture) Close() error {
	c.active.Add(-1)
	return nil
}

func (c *patternFixtureCapture) Visit(ctx context.Context, start, end time.Time, from, through uint64, work *store.QueryWork, visit patterns.Visitor) error {
	for i := through; i > from; i-- {
		if err := work.Charge(1); err != nil {
			return err
		}
		row := c.rows[i-1]
		if row.TS.Before(start) || !row.TS.Before(end) {
			continue
		}
		if err := visit(i-1, row); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func newPatternFixture(t *testing.T, rows []store.Row) *patternFixture {
	t.Helper()
	f := &patternFixture{rows: rows}
	f.learner = patterns.Start(t.Context(), func(ctx context.Context, work *store.QueryWork) (patterns.CommittedRows, error) {
		return f.OpenPatternRows(ctx, work)
	}, nil)
	t.Cleanup(func() {
		f.learner.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := f.learner.Wait(ctx); err != nil || f.active.Load() != 0 {
			t.Errorf("learner wait = %v, open captures = %d", err, f.active.Load())
		}
	})
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for f.PatternModel().Through() < uint64(len(rows)) {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("learner failed to publish the test model")
		}
	}
	f.learner.Stop()
	if err := f.learner.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestPatternsRowsMatchBeforeLimitAndPreserveRawOrder(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const raw = "  dispatch attempt=+010 peer=192.0.2.11 <script>\r\n"
	f := newPatternFixture(t, []store.Row{
		{TS: t0, Line: "dispatch attempt=-1 peer=192.0.2.10 <script>"},
		{TS: t0.Add(2 * time.Second), Line: "dispatch attempt=11 peer=192.0.2.12 <script>"},
		{TS: t0.Add(time.Second), Line: raw},
		{TS: t0.Add(time.Second), Line: "dispatch attempt=10 peer=192.0.2.14 <script>"},
		{TS: t0.Add(3 * time.Second), Line: "dispatch attempt=20 peer=192.0.2.15 <script>"},
	})
	a := NewWithPageSourceAndQueryResources(f, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	template := f.PatternModel().Catalog()[0]
	field := template.Fields[0].ID
	q := url.Values{
		"start": {"2026-01-01T00:00:00Z"}, "end": {"2026-01-01T00:00:03Z"},
		"pattern": {template.ID}, "field": {field}, "op": {"gte"}, "value": {"10"}, "limit": {"1"},
	}
	get := func(path string, expected int) string {
		t.Helper()
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil))
		if w.Code != expected {
			t.Fatalf("%s returned %d: %s", path, w.Code, w.Body)
		}
		if f.active.Load() != 0 {
			t.Fatal("request leaked its capture")
		}
		return w.Body.String()
	}
	var row patternRow
	if err := json.Unmarshal([]byte(get(patternsRowsPath, 200)), &row); err != nil {
		t.Fatal(err)
	}
	if row.Line != raw || row.TS != "2026-01-01T00:00:01Z" || row.Pattern != template.ID ||
		len(row.Fields) != 2 || row.Fields[0] != (patterns.Value{ID: field, Type: patterns.Integer, Value: float64(10)}) {
		t.Fatalf("unexpected exact first match: %+v", row)
	}
	q.Set("limit", "1000")
	body := strings.Split(strings.TrimSpace(get(patternsRowsPath, 200)), "\n")
	if len(body) != 3 || !strings.Contains(body[1], "192.0.2.14") {
		t.Fatalf("wrong timestamp/ordinal order or half-open window: %s", body)
	}
	html := get(patternsPath, 200)
	if !strings.Contains(html, "attempt (integer, inferred)") || !strings.Contains(html, "&lt;script&gt;\r\n") {
		t.Fatalf("patterns view lost inferred typing or raw escapes: %s", html)
	}
	q.Set("value", "21")
	if html := get(patternsPath, 200); !strings.Contains(html, "No matching rows.") ||
		!strings.Contains(html, `value="`+field+`" selected>attempt (integer, inferred)</option>`) {
		t.Fatalf("empty filter lost the selected field: %s", html)
	}
	q.Set("field", template.Fields[1].ID)
	get(patternsRowsPath, http.StatusBadRequest)
	q.Add("field", field)
	get(patternsRowsPath, http.StatusBadRequest)

	w := httptest.NewRecorder()
	a.MetricsHandler(func() MetricsGauges { return MetricsGauges{} })(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(w.Body.String(), "bog_patterns_lag_rows 0\n") {
		t.Fatal("OpenMetrics output missing learner lag")
	}
	samples := metricsSamples(t, w)
	// Each of the four admitted scans reconstructed four candidates, even
	// when a filter or the result limit discarded them.
	requireMetric(t, samples, "bog_pattern_query_raw_rows_total", 16)
	requireMetric(t, samples, "bog_pattern_query_full_blocks_total", 0)
}

func TestPatternsAdmissionAndCaptureCleanup(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := newPatternFixture(t, []store.Row{{TS: t0, Line: "work n=1"}, {TS: t0, Line: "work n=2"}})
	path := patternsRowsPath + "?start=2026-01-01T00:00:00Z&end=2026-01-01T00:00:01Z"
	for _, tc := range []struct {
		name  string
		work  uint64
		scan  uint64
		slots uint64
		want  string
		rows  float64
	}{
		{"work budget", 1, 1 << 20, 1, "query work budget exhausted", 1},
		{"scan budget", 1 << 20, 1, 1, ErrQueryScanCapacityExhausted.Error(), 0},
		{"capture budget", 1 << 20, 1 << 20, 0, ErrQueryCaptureCapacityExhausted.Error(), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := NewWithPageSourceAndQueryResources(f, nil, 1<<20, 1, tc.work,
				QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: tc.scan, Captures: tc.slots})
			closeRetirementTestAPI(t, a)
			w := httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			assertQueryRejection(t, w, http.StatusServiceUnavailable, tc.want)
			if f.active.Load() != 0 || a.initResources().scan.used != 0 {
				t.Fatal("refusal leaked a capture or scan reservation")
			}
			samples := scrapeTestMetrics(t, a)
			requireMetric(t, samples, "bog_pattern_query_raw_rows_total", tc.rows)
			requireMetric(t, samples, "bog_pattern_query_full_blocks_total", 0)
		})
	}
}

type matchingPatternFixture struct{ *patternFixture }

func (f matchingPatternFixture) OpenPatternRows(context.Context, *store.QueryWork) (PatternRows, error) {
	f.active.Add(1)
	return &matchingPatternCapture{patternFixtureCapture{f.patternFixture}}, nil
}

type matchingPatternCapture struct{ patternFixtureCapture }

func (c *matchingPatternCapture) VisitMatching(ctx context.Context, start, end time.Time, from, through uint64, model *patterns.Model, _ patterns.Predicate, work *store.QueryWork, observer *PatternQueryObserver, visit patterns.Visitor) error {
	if model != c.PatternModel() || through != model.Through() {
		return errors.New("unexpected model or ordinal boundary")
	}
	observer.FullBlockUnpacked() // This fixture materializes a full payload.
	return c.Visit(ctx, start, end, from, through, work, func(ordinal uint64, row store.Row) error {
		observer.RawRowReconstructed()
		return visit(ordinal, row)
	})
}

func TestPatternsMatchingSourceReportsWorkOnFailure(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := newPatternFixture(t, []store.Row{{TS: t0, Line: "work n=1"}, {TS: t0, Line: "work n=2"}})
	a := NewWithPageSourceAndQueryResources(matchingPatternFixture{f}, nil, DefaultQueryMaxResponseBytes, 1, 1, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	out := httptest.NewRecorder()
	path := patternsRowsPath + "?start=2026-01-01T00:00:00Z&end=2026-01-01T00:00:01Z"
	a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, path, nil))
	assertQueryRejection(t, out, http.StatusServiceUnavailable, store.ErrQueryWorkExhausted.Error())
	samples := scrapeTestMetrics(t, a)
	requireMetric(t, samples, "bog_pattern_query_raw_rows_total", 1)
	requireMetric(t, samples, "bog_pattern_query_full_blocks_total", 1)
}

func TestScopedPatternsUseProjectSearchGate(t *testing.T) {
	source := newPatternFixture(t, nil)
	resources := NewProjectQueryResources(DefaultQueryResourceLimits(), 2, func() { t.Error("unexpected uncertain append") })
	handler, _ := newProjectTestHandler(t, resources, source, source, nil, nil)
	gate := &searchTestGate{inFlight: 1}
	setSearchTestGate(handler.(*projectHandler), "a", gate)
	for _, path := range []string{patternsPath, patternsRowsPath + "?start=2026-01-01T00:00:00Z&end=2026-01-01T00:00:01Z"} {
		req := httptest.NewRequest(http.MethodGet, "/projects/a"+path, nil)
		req.SetBasicAuth("reader", "fixture")
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		assertProjectSearchRefusal(t, out)
	}
	if gate.inFlight != 1 || gate.refused != 2 {
		t.Fatalf("patterns routes did not share the scoped gate: %+v", gate)
	}
}
