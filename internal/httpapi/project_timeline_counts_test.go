package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const countsQuery = "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:03:00Z&step=60&class_uid=4002&group=project"

func TestTimelineCountRequest(t *testing.T) {
	for _, tc := range []struct {
		name, key, value string
		buckets          int
	}{
		{"three buckets", "step", "60", 3},
		{"exactly 120", "end", "2026-01-02T02:00:00Z", 120},
		{"121 buckets", "end", "2026-01-02T02:00:00.000000001Z", 0},
		{"clipped final bucket", "end", "2026-01-02T00:02:00.000000001Z", 3},
		{"non-UTC offset", "end", "2026-01-01T19:02:00-05:00", 2},
		{"equal bounds", "end", "2026-01-02T00:00:00Z", 0},
		{"backward bounds", "end", "2026-01-01T00:00:00Z", 0},
		{"offset overflow", "end", "2026-01-02T00:00:00+00:60", 0},
		{"whole second step", "step", "0.5", 0},
		{"negative step", "step", "-60", 0},
		{"maximum uint step", "step", "18446744073709551615", 1},
		{"overflowing step", "step", "18446744073709551616", 0},
		{"unsupported class", "class_uid", "4003", 0},
		{"foreign group", "group", "status_id", 0},
		{"foreign filter", "status_id", "2", 0},
		{"HTTP method group", "group", "http_request.http_method", 3},
		{"HTTP method filter", "http_request.http_method", "GET", 0},
		{"exact code", "http_response.code", "503", 3},
		{"invalid code", "http_response.code", "600", 0},
		{"valid IP", "src_endpoint.ip", "2001:0DB8::1", 3},
		{"unknown filter", "limit", "5", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := url.ParseQuery(countsQuery[1:])
			if err != nil {
				t.Fatal(err)
			}
			q.Set(tc.key, tc.value)
			req, err := parseTimelineCounts(q)
			if tc.buckets == 0 {
				if err == nil {
					t.Fatal("accepted invalid query")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			b := req.buckets()
			if len(b) != tc.buckets || b[0].Start != req.events.Start || b[len(b)-1].End != req.events.End || req.events.Limit != 0 {
				t.Fatalf("unexpected bucket plan %+v, exhaustive request %+v", b, req.events)
			}
			for i, bucket := range b {
				if i > 0 && b[i-1].End != bucket.Start {
					t.Fatalf("discontinuous buckets at %d", i)
				}
				if req.bucketIndex(bucket.Start) != i || req.bucketIndex(bucket.End.Add(-time.Nanosecond)) != i {
					t.Fatalf("incorrect assignment of edge timestamps at %d: %+v", i, bucket)
				}
			}
		})
	}
}

func TestTimelineCountWideAndFractionalRanges(t *testing.T) {
	for _, tc := range []struct {
		start, end, step string
		want             []string
	}{
		{"0001-01-01T00:00:00Z", "9999-01-01T00:00:00Z", "100000000000",
			[]string{"0001-01-01T00:00:00Z", "3169-11-16T09:46:40Z", "6338-10-01T19:33:20Z", "9507-08-17T05:20:00Z"}},
		{"2026-01-02T00:00:00.75Z", "2026-01-02T00:00:03.5Z", "1",
			[]string{"2026-01-02T00:00:00.75Z", "2026-01-02T00:00:01.75Z", "2026-01-02T00:00:02.75Z"}},
	} {
		q := url.Values{"start": {tc.start}, "end": {tc.end}, "step": {tc.step}, "class_uid": {"3002"}, "group": {"status_id"}}
		req, err := parseTimelineCounts(q)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for i, b := range req.buckets() {
			got = append(got, b.Start.Format(time.RFC3339Nano))
			if req.bucketIndex(b.End.Add(-time.Nanosecond)) != i {
				t.Fatalf("%v has incorrect final index", b)
			}
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("got %v want %v", got, tc.want)
		}
	}
}

type countTestSource struct {
	*legacyPageSource
	opens, closes int
	bound         uint64
	closeErr      error
	events        []EventRow
	scan          func(*store.QueryWork) error
}

func (*countTestSource) PageScanBytes(PageRequest) uint64     { return 1 }
func (s *countTestSource) EventScanBytes(EventRequest) uint64 { return s.bound }
func (s *countTestSource) OpenEvents(_ context.Context, req EventRequest, work *store.QueryWork) (EventCapture, error) {
	if req.Limit != 0 || req.ScanBytes != s.bound {
		return nil, errPageSourceContract
	}
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	s.opens++
	return s, nil
}

func (s *countTestSource) Scan(_ context.Context, req EventRequest, work *store.QueryWork, visit func(EventRow) error) error {
	for _, row := range s.events {
		if !row.Raw.TS.Before(req.Start) && row.Raw.TS.Before(req.End) && req.Filter.Matches(row.Event) {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	if s.scan != nil {
		return s.scan(work)
	}
	return nil
}

func (s *countTestSource) Close() error {
	s.closes++
	return s.closeErr
}

func countRequestTestRow(seconds int, code int, path string) EventRow {
	ts := time.Date(2026, 1, 2, 0, 0, seconds, 0, time.UTC)
	return EventRow{Raw: store.Row{TS: ts}, Event: ingest.OCSFEvent{Event: ingest.Event{
		ClassUID: ingest.HTTPActivity, Code: code, Path: path, Method: "GET",
	}}}
}

func TestSharedTimelineCountRoute(t *testing.T) {
	a, b, private := &countTestSource{}, &countTestSource{}, &countTestSource{}
	dup := countRequestTestRow(60, 503, "/items")
	a.events = []EventRow{countRequestTestRow(-1, 200, "/items"), countRequestTestRow(0, 200, "/<café>&"),
		dup, dup, countRequestTestRow(180, 503, "/items")}
	private.events = []EventRow{countRequestTestRow(2, 418, "/private")}
	limits := QueryResourceLimits{ScanBytes: 1024, ResponseBytes: 1 << 20, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, a, b, private)
	for _, tc := range []struct {
		method, path, account string
		code                  int
	}{
		{"GET", projectTimelineCountsPath + "?%zz", "", 401},
		{"GET", projectTimelineCountsPath + "?%zz", "writer", 403},
		{"POST", projectTimelineCountsPath + "?%zz", "reader", 405},
		{"GET", "/projects/timeline/%63ounts", "reader", 404},
		{"GET", projectTimelineCountsPath + "/", "reader", 404},
		{"GET", projectTimelineCountsPath + "?%zz", "reader", 400},
		{"GET", projectTimelineCountsPath + countsQuery + "&group=project", "reader", 400},
		{"PATCH", "/projects/a/query", "reader", 405},
	} {
		out := httptest.NewRecorder()
		h.ServeHTTP(out, sharedTimelineTestRequest(t.Context(), tc.method, tc.path, tc.account))
		if out.Code != tc.code || strings.Contains(out.Body.String(), "<table") {
			t.Fatalf("%s %s = %d %q, want %d", tc.method, tc.path, out.Code, out.Body, tc.code)
		}
		if tc.method == "POST" && out.Header().Get("Allow") != "GET" {
			t.Fatal("missing Allow header for rejected POST")
		}
	}
	form := sharedTimelineTestGet(t, h, projectTimelineCountsPath, "reader")
	if form.Code != 200 || !strings.Contains(form.Body.String(), `method="get" action="/projects/timeline/counts"`) ||
		strings.Contains(form.Body.String(), "<table") || a.opens+b.opens+private.opens != 0 {
		t.Fatalf("unsubmitted count form = %d %s", form.Code, form.Body)
	}
	for _, tc := range []struct {
		group, suffix string
		want          []string
	}{
		{"project", "", []string{`data-series="a"`, `<td data-count="1"><a href="`, `>1</a></td><td data-count="2"><a href="`,
			`data-series="b"`, `<td data-count="0">0</td><td data-count="0">0</td><td data-count="0">0</td>`}},
		{"http_response.code", "&http_response.code=503", []string{`data-series="503"`,
			`<td data-count="0">0</td><td data-count="2"><a href="`, `>2</a></td><td data-count="0">0</td>`}},
		{"http_request.url.path", "", []string{`data-series="/&lt;café&gt;&amp;"`, `data-series="/items"`}},
		{"http_request.http_method", "", []string{`data-series="GET"`,
			`<td data-count="1"><a href="`, `>1</a></td><td data-count="2"><a href="`, `>2</a></td><td data-count="0">0</td>`}},
		{"http_response.code", "&src_endpoint.ip=2001:db8::2", []string{"No matching field values.", `id="event-counts-table"`}},
	} {
		path := projectTimelineCountsPath + strings.Replace(countsQuery, "group=project", "group="+tc.group, 1) + tc.suffix
		out := sharedTimelineTestGet(t, h, path, "reader")
		body := out.Body.String()
		if out.Code != 200 || strings.Contains(body, "private") || strings.Count(body, "data-bucket-start=") != 3 {
			t.Fatalf("group %s = %d %s", tc.group, out.Code, body)
		}
		for _, want := range tc.want {
			if !strings.Contains(body, want) {
				t.Errorf("group %s missing %q", tc.group, want)
			}
		}
	}
	if a.opens != 5 || b.opens != 5 || a.closes != a.opens || b.closes != b.opens || private.opens != 0 {
		t.Fatalf("unbalanced or unauthorized captures: a %d/%d, b %d/%d, private %d", a.opens, a.closes, b.opens, b.closes, private.opens)
	}
	assertSharedTimelineDrained(t, h)
}

func TestSharedTimelineCountRefusesAtomically(t *testing.T) {
	for _, tc := range []struct {
		name, message        string
		scan, work, response uint64
		maxBytes, status     int
		closeErr             error
		wantB                int
	}{
		{"shared work", "query work budget exhausted", 1024, 3000, 1 << 20, 1 << 20, 503, nil, 1},
		{"second scan", "query scan capacity exhausted", 512, 1 << 20, 1 << 20, 1 << 20, 503, nil, 0},
		{"capture release", "query failed", 1024, 1 << 20, 1 << 20, 1 << 20, 500, errors.New("fixture close failed"), 1},
		{"accumulator cap", "query response capacity exhausted", 1024, 1 << 20, 1600, 1 << 20, 503, nil, 0},
		{"HTML cap", "query response capacity exhausted", 1024, 1 << 20, 1 << 20, 32, 503, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &countTestSource{bound: 512, events: []EventRow{countRequestTestRow(1, 503, "/a")}}
			b := &countTestSource{bound: 1024, closeErr: tc.closeErr, events: []EventRow{countRequestTestRow(61, 200, "/b")}}
			a.scan = func(work *store.QueryWork) error {
				return work.Charge(2000)
			}
			b.scan = func(work *store.QueryWork) error {
				if a.opens != 1 || a.closes != 1 {
					return errors.New("first capture remained live")
				}
				return work.Charge(2000)
			}
			h := newSharedTimelineTestHandler(t, QueryResourceLimits{Captures: 1, ScanBytes: tc.scan, ResponseBytes: tc.response},
				tc.maxBytes, tc.work, a, b, &countTestSource{})
			out := sharedTimelineTestGet(t, h, projectTimelineCountsPath+countsQuery, "reader")
			assertQueryRejection(t, out, tc.status, tc.message)
			if a.opens != 1 || a.closes != 1 || b.opens != tc.wantB || b.closes != tc.wantB {
				t.Fatalf("unbalanced captures: a %d/%d, b %d/%d", a.opens, a.closes, b.opens, b.closes)
			}
			assertSharedTimelineDrained(t, h)
		})
	}
}

func TestSharedTimelineCountCancellationReleasesAdmission(t *testing.T) {
	gate := newResourceTestGate(t)
	defer gate.unblock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a := &countTestSource{}
	b := &countTestSource{scan: func(work *store.QueryWork) error {
		gate.wait(ctx)
		return work.Charge()
	}}
	h := newSharedTimelineTestHandler(t, QueryResourceLimits{Captures: 1, ScanBytes: 1024, ResponseBytes: 1 << 20},
		1<<20, 1<<20, a, b, &countTestSource{})
	out := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(out, sharedTimelineTestRequest(ctx, http.MethodGet, projectTimelineCountsPath+countsQuery, "reader"))
	}()
	waitForAdmission(t, gate.entered, "second event capture")
	assertQueryRejection(t, sharedTimelineTestGet(t, h, "/projects/a"+queryBounds, "reader"), 503, "query capacity exhausted")
	cancel()
	waitForAdmission(t, done, "canceled event scan")
	assertQueryRejection(t, out, http.StatusRequestTimeout, "request cancelled")
	assertSharedTimelineDrained(t, h)

	b.scan = nil
	if out := sharedTimelineTestGet(t, h, projectTimelineCountsPath+countsQuery, "reader"); out.Code != 200 {
		t.Fatalf("retry = %d %s", out.Code, out.Body)
	}
	assertSharedTimelineDrained(t, h)
}
