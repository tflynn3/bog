package httpapi

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"bog/internal/store"
	"bog/internal/streampolicy"
)

type sharedTimelineTestSource struct {
	watchTestSource
	opens      atomic.Int32
	scanBytes  uint64
	beforeScan func(context.Context, *store.QueryWork) error
	closeErr   error
}

func (s *sharedTimelineTestSource) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (TimelineWatchCapture, error) {
	s.opens.Add(1)
	capture, err := s.watchTestSource.OpenTimelineWatch(ctx, work)
	if err != nil {
		return nil, err
	}
	return sharedTimelineTestCapture{capture, s}, nil
}

type sharedTimelineTestCapture struct {
	TimelineWatchCapture
	source *sharedTimelineTestSource
}

func (c sharedTimelineTestCapture) ScanBytes(baseline bool) uint64 {
	if c.source.scanBytes != 0 {
		return c.source.scanBytes
	}
	return c.TimelineWatchCapture.ScanBytes(baseline)
}

func (c sharedTimelineTestCapture) Baseline(ctx context.Context, filter PageFilter, work *store.QueryWork, visit func(TimelineWatchRow) error) error {
	if c.source.beforeScan != nil {
		if err := c.source.beforeScan(ctx, work); err != nil {
			return err
		}
	}
	return c.TimelineWatchCapture.Baseline(ctx, filter, work, visit)
}

func (c sharedTimelineTestCapture) Close() error {
	return errors.Join(c.TimelineWatchCapture.Close(), c.source.closeErr)
}

func newSharedTimelineTestHandler(t *testing.T, limits QueryResourceLimits, maxBytes int, work uint64, a, b, c PageSource) *projectHandler {
	t.Helper()
	resources := NewProjectQueryResources(limits, 1, func() { t.Error("unexpected uncertain append") })
	policy := &streampolicy.Engine{}
	revision := streampolicy.Revision{Number: 1}
	accounts := make(map[string]ProjectAccount)
	for _, name := range []string{"reader", "writer", "lead", "mixed", "analyst"} {
		accounts[name] = ProjectAccount{PasswordDigest: sha256.Sum256([]byte("fixture"))}
	}
	projects := make(map[string]ProjectHandlers)
	for id, source := range map[string]PageSource{"a": a, "b": b, "c": c} {
		scope := ProjectScope(id)
		revision.Streams = append(revision.Streams, streampolicy.StreamPolicy{Scope: scope, RedactionVersion: "fixture"})
		revision.Grants = append(revision.Grants,
			streampolicy.Grant{Principal: "writer", Scope: scope, Ingest: true},
			streampolicy.Grant{Principal: "lead", Scope: scope, Query: true, Export: true},
			streampolicy.Grant{Principal: "mixed", Scope: scope, Query: id != "c", Export: id != "b"},
			streampolicy.Grant{Principal: "analyst", Scope: scope, Query: true, Export: id != "c"})
		if id != "c" {
			revision.Grants = append(revision.Grants, streampolicy.Grant{Principal: "reader", Scope: scope, Query: true})
		}
		api := NewWithPageSourceAndQueryResources(source, nil, maxBytes, 1, work, limits, resources)
		closeRetirementTestAPI(t, api)
		projects[id] = ProjectHandlers{API: api}
	}
	if err := policy.Activate(revision); err != nil {
		t.Fatal(err)
	}
	return NewProjectHandlerWithTimeline(policy, accounts, projects, nil, resources, maxBytes, work).(*projectHandler)
}

func sharedTimelineTestRequest(ctx context.Context, method, path, account string) *http.Request {
	r := httptest.NewRequestWithContext(ctx, method, path, nil)
	if account != "" {
		r.SetBasicAuth(account, "fixture")
	}
	return r
}

func sharedTimelineTestGet(t *testing.T, h http.Handler, path, account string) *httptest.ResponseRecorder {
	t.Helper()
	out := httptest.NewRecorder()
	h.ServeHTTP(out, sharedTimelineTestRequest(t.Context(), http.MethodGet, path, account))
	return out
}

func assertSharedTimelineDrained(t *testing.T, h *projectHandler, sources ...*sharedTimelineTestSource) {
	t.Helper()
	pool := h.timeline.resources
	for _, source := range sources {
		if got := source.pinned(); got != 0 {
			t.Errorf("source still pinned %d times", got)
		}
	}
	if len(pool.querySlots) != 0 || len(pool.queries.sharedCaptures) != 0 ||
		pool.queries.scan.used != 0 || pool.queries.response.used != 0 {
		t.Fatal("shared timeline leaked admission")
	}
}

func TestSharedTimelineRequestValidation(t *testing.T) {
	source := &sharedTimelineTestSource{}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, source, source, source)
	for _, tc := range []struct {
		name, method, path, account string
		status                      int
		want                        string
	}{
		{"authentication first", "GET", projectTimelinePath + "?%zz", "", 401, "unauthorized\n"},
		{"authorization first", "GET", projectTimelinePath + "?%zz", "writer", 403, "forbidden\n"},
		{"method first", "PATCH", projectTimelinePath + "?%zz", "reader", 405, "method not allowed\n"},
		{"escaped route", "GET", "/projects/%74imeline", "reader", 404, "404 page not found\n"},
		{"watch endpoint", "GET", projectTimelinePath + "/watch", "reader", 404, "404 page not found\n"},
		{"invalid percent escape", "GET", projectTimelinePath + "?%zz", "reader", 400, "invalid query\n"},
		{"missing value", "GET", projectTimelinePath + "?start=2026-01-02T00:00:00Z&key=request", "reader", 400, "invalid filter\n"},
		{"repeated identifier", "GET", projectTimelinePath + watchTestQuery + "&key=host", "reader", 400, ""},
		{"invalid range", "GET", projectTimelinePath + "?start=2026-01-02T00:00:00Z&end=2026-01-01T00:00:00Z&key=request&value=r", "reader", 400, "invalid range\n"},
		{"authorized project query method", "PATCH", "/projects/a/query", "reader", 405, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := httptest.NewRecorder()
			h.ServeHTTP(out, sharedTimelineTestRequest(t.Context(), tc.method, tc.path, tc.account))
			if out.Code != tc.status || tc.want != "" && out.Body.String() != tc.want {
				t.Fatalf("response = %d %q, want %d %q", out.Code, out.Body, tc.status, tc.want)
			}
			if tc.status == 401 && !strings.HasPrefix(out.Header().Get("WWW-Authenticate"), "Basic ") {
				t.Fatal("missing Basic authentication challenge")
			}
			if tc.path == projectTimelinePath+"?%zz" && tc.status == 405 && out.Header().Get("Allow") != http.MethodGet {
				t.Fatalf("Allow = %q", out.Header().Get("Allow"))
			}
		})
	}
	form := sharedTimelineTestGet(t, h, projectTimelinePath, "reader")
	if form.Code != 200 || !strings.Contains(form.Body.String(), `action="/projects/timeline"`) {
		t.Fatalf("timeline form = %d %s", form.Code, form.Body)
	}
	for _, account := range []string{"reader", "writer"} {
		home := sharedTimelineTestGet(t, h, "/", account)
		link := strings.Contains(home.Body.String(), `href="/projects/timeline">Incident timeline</a>`)
		if home.Code != 200 || link != (account == "reader") {
			t.Fatalf("home page for %s = %d %s", account, home.Code, home.Body)
		}
	}
	if got := source.opens.Load(); got != 0 {
		t.Fatalf("opened a retained view %d times without a valid search", got)
	}
	assertSharedTimelineDrained(t, h, source)
}

func TestSharedTimelineWindowOwnedRows(t *testing.T) {
	a, b, c := &sharedTimelineTestSource{}, &sharedTimelineTestSource{}, &sharedTimelineTestSource{}
	const cl = `192.0.2.8 - - [02/Jan/2026:00:00:03 +0000] "GET /jobs?request_id=r-7 HTTP/1.1" 503 91`
	a.append(5, "a after")
	a.append(3, "request_id=r-7 a-first")
	a.append(1, "a before <b>&")
	a.append(3, "request_id=r-7 a-second")
	a.append(0, "expired")
	b.append(3, cl)
	b.append(6, "exclusive end")
	c.append(4, "request_id=r-7 private")
	b.beforeScan = func(context.Context, *store.QueryWork) error {
		if a.pinned() != 0 {
			return errors.New("a's capture was held into b's scan")
		}
		return nil
	}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, c)
	path := projectTimelinePath + "?start=2026-01-02T00:00:01Z&end=2026-01-02T00:00:06Z&key=request&value=r-7"
	seen := false
	view, filter, err := parseTimelineQuery(sharedTimelineTestRequest(t.Context(), http.MethodGet, path, "reader"))
	if err != nil {
		t.Fatal(err)
	}
	queryAdmissionWithSlots(h.timeline.resources.querySlots, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		err = h.withProjectTimelineWindow(t.Context(), h.searchableProjects("reader"), view, filter,
			func(window timelineView, memory *queryReservation, _ *store.QueryWork) error {
				seen = true
				if window.Omitted || len(window.Rows) != 3 || memory.bytes <= timelineWatchWindowBytes ||
					a.pinned() != 0 || b.pinned() != 0 {
					t.Fatalf("callback window = %+v, charged %d bytes", window, memory.bytes)
				}
				var ids []string
				for _, row := range window.Rows {
					ids = append(ids, string(row.Position))
				}
				wantIDs := []string{"a/2026-01-02T00:00:03Z/1", "a/2026-01-02T00:00:03Z/3", "b/2026-01-02T00:00:03Z/0"}
				if !slices.Equal(ids, wantIDs) {
					t.Fatalf("window row IDs = %v, want %v", ids, wantIDs)
				}
				first, second, third := window.Rows[0], window.Rows[1], window.Rows[2]
				if first.Previous != "a before <b>&" || first.Next != second.Row.Line ||
					second.Previous != first.Row.Line || second.Next != "a after" ||
					third.HasPrevious || third.HasNext || third.Row.Line != cl ||
					third.Event.ClassUID != 4002 || third.Event.Code != 503 {
					t.Fatalf("unexpected context or projection: %+v", window.Rows)
				}
				return nil
			})
	})).ServeHTTP(httptest.NewRecorder(), sharedTimelineTestRequest(t.Context(), http.MethodGet, path, "reader"))
	if err != nil || !seen || c.opens.Load() != 0 {
		t.Fatalf("callback = %t, err = %v, denied source opens = %d", seen, err, c.opens.Load())
	}
	assertSharedTimelineDrained(t, h, a, b, c)
}

func TestSharedTimelineRefusalIsAtomic(t *testing.T) {
	for _, tc := range []struct {
		name, diagnostic     string
		scan, work, response uint64
		maxBytes, status     int
		closeErr             error
	}{
		{"second scan bytes", "query scan capacity exhausted", 1024, 1 << 20, 1 << 20, 1 << 20, 503, nil},
		{"second work charge", "query work budget exhausted", 2048, 20000, 1 << 20, 1 << 20, 503, nil},
		{"owned row bytes", "query response capacity exhausted", 2048, 1 << 20, timelineWatchWindowBytes + 4096, 1 << 20, 503, nil},
		{"encoded HTML cap", "query response capacity exhausted", 2048, 1 << 20, 1 << 20, 1, 503, nil},
		{"second capture close", "query failed", 2048, 1 << 20, 1 << 20, 1 << 20, 500, errors.New("fixture close failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &sharedTimelineTestSource{}
			b := &sharedTimelineTestSource{scanBytes: 2048, closeErr: tc.closeErr}
			a.append(1, "request_id=r-7 a")
			b.append(2, "request_id=r-7 "+strings.Repeat("b", 1024))
			if tc.name == "second work charge" {
				charge := func(_ context.Context, work *store.QueryWork) error { return work.Charge(10000) }
				a.beforeScan, b.beforeScan = charge, charge
			}
			limits := QueryResourceLimits{Captures: 1, ScanBytes: tc.scan, ResponseBytes: tc.response}
			h := newSharedTimelineTestHandler(t, limits, tc.maxBytes, tc.work, a, b, &sharedTimelineTestSource{})
			out := sharedTimelineTestGet(t, h, projectTimelinePath+watchTestQuery, "reader")
			assertQueryRejection(t, out, tc.status, tc.diagnostic)
			if a.opens.Load() != 1 || b.opens.Load() != 1 {
				t.Fatalf("source opens = %d, %d", a.opens.Load(), b.opens.Load())
			}
			assertSharedTimelineDrained(t, h, a, b)
		})
	}
}

func TestSharedTimelineCancellationReleasesAdmission(t *testing.T) {
	gate := newResourceTestGate(t)
	defer gate.unblock()
	a := &sharedTimelineTestSource{}
	a.append(1, "request_id=r-7 a")
	b := &sharedTimelineTestSource{beforeScan: func(ctx context.Context, _ *store.QueryWork) error {
		gate.wait(ctx)
		return ctx.Err()
	}}
	limits := QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 1024, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, &sharedTimelineTestSource{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan *httptest.ResponseRecorder, 1)
	path := projectTimelinePath + watchTestQuery
	go func() {
		out := httptest.NewRecorder()
		h.ServeHTTP(out, sharedTimelineTestRequest(ctx, http.MethodGet, path, "reader"))
		done <- out
	}()
	waitForAdmission(t, gate.entered, "second timeline source")
	assertQueryRejection(t, sharedTimelineTestGet(t, h, "/projects/a"+queryBounds, "reader"), 503, "query capacity exhausted")
	cancel()
	assertQueryRejection(t, waitForAdmission(t, done, "canceled timeline"), 408, "request cancelled")
	assertSharedTimelineDrained(t, h, a, b)
	b.beforeScan = nil
	if out := sharedTimelineTestGet(t, h, path, "reader"); out.Code != 200 {
		t.Fatalf("retry = %d %s", out.Code, out.Body)
	}
	assertSharedTimelineDrained(t, h, a, b)
}
