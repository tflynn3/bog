package httpapi

import (
	"context"
	"encoding/json"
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
	// Commit another matching row after the learned snapshot was published.
	f.rows = append(f.rows, store.Row{TS: t0, Line: "dispatch attempt=12 peer=192.0.2.16 <script>"})
	a := NewWithPageSourceAndQueryResources(f, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	template := f.PatternModel().Catalog()[0]
	field := template.Fields[0].ID
	q := url.Values{
		"start": {"2026-01-01T00:00:00Z"}, "end": {"2026-01-01T00:00:03Z"},
		"pattern": {strings.ToUpper(template.ID)}, "field": {field}, "op": {"gte"}, "value": {"10"}, "limit": {"1"},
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
	if !strings.Contains(html, `value="`+template.ID+`" selected`) || !strings.Contains(html, "&lt;script&gt;&#13;\n") {
		t.Fatalf("patterns view lost inferred typing or raw escapes: %s", html)
	}
	q.Set("value", "21")
	if html := get(patternsPath, 200); !strings.Contains(html, "No matching rows.") ||
		!strings.Contains(html, `value="`+field+`" data-type="integer" selected>attempt (integer, inferred)</option>`) {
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
}

func TestPatternsPageReflectsLearnedCatalog(t *testing.T) {
	for _, tc := range []struct {
		name         string
		lines        []string
		patternForm  bool
		fieldControl bool
		status       string
	}{
		{name: "empty", status: "No recurring patterns learned yet."},
		{name: "one-off", lines: []string{"dispatch attempt=1"}, status: "No recurring patterns learned yet."},
		{name: "no varying fields", lines: []string{"dispatch attempt=1", "dispatch attempt=1"}, patternForm: true, status: "No inferred fields."},
		{name: "inferred integer", lines: []string{"dispatch attempt=1", "dispatch attempt=2"}, patternForm: true, fieldControl: true, status: "attempt (integer, inferred)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([]store.Row, 0, len(tc.lines))
			for _, line := range tc.lines {
				rows = append(rows, store.Row{TS: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Line: line})
			}
			source := newPatternFixture(t, rows)
			a := NewWithPageSourceAndQueryResources(source, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
			closeRetirementTestAPI(t, a)
			w := httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, patternsPath, nil))
			body := w.Body.String()
			if w.Code != http.StatusOK || !strings.Contains(body, tc.status) ||
				strings.Contains(body, `id="pattern-search-form"`) != tc.patternForm ||
				strings.Contains(body, `name="field"`) != tc.fieldControl || strings.Contains(body, "No matching rows.") {
				t.Fatalf("unexpected catalog response (HTTP %d): %s", w.Code, body)
			}
		})
	}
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
	}{
		{"work budget", 1, 1 << 20, 1, "query work budget exhausted"},
		{"scan budget", 1 << 20, 1, 1, ErrQueryScanCapacityExhausted.Error()},
		{"capture budget", 1 << 20, 1 << 20, 0, ErrQueryCaptureCapacityExhausted.Error()},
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
		})
	}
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
