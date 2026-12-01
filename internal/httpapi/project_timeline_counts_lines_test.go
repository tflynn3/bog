package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const countLinesQuery = "?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00.3Z&class_uid=4002&group=http_response.code&series=503"

func TestTimelineCountCellRoundTrip(t *testing.T) {
	start := time.Date(2026, 1, 1, 16, 1, 0, 120000000, time.FixedZone("PST", -8*3600))
	end := start.Add(180 * time.Millisecond)
	for _, tc := range []struct {
		class        int
		group, input string
		value        timelineCountValue
	}{
		{ingest.HTTPActivity, "project", "api-1", timelineCountValue{Text: "api-1"}},
		{ingest.HTTPActivity, "http_response.code", "503", timelineCountValue{Number: 503}},
		{ingest.HTTPActivity, timelineCountHTTPMethod, "get+v2", timelineCountValue{Text: "get+v2"}},
		{ingest.HTTPActivity, "http_request.url.path", "/café/%2F?<x>&+", timelineCountValue{Text: "/café/%2F?<x>&+"}},
		{ingest.Authentication, "src_endpoint.ip", "2001:0DB8::1", timelineCountValue{Text: "2001:db8::1"}},
		{ingest.Authentication, "status_id", "1", timelineCountValue{Number: 1}},
		{ingest.AccountChange, "activity_id", "6", timelineCountValue{Number: 6}},
		{ingest.AccountChange, "user.uid", "0004", timelineCountValue{Text: "0004"}},
		{ingest.AccountChange, "user.name", "<café> + ", timelineCountValue{Text: "<café> + "}},
		{ingest.ProcessActivity, "actor.user.uid", "00123", timelineCountValue{Text: "00123"}},
		{ingest.ProcessActivity, "process.cmd_line", " ls >/tmp/file  ", timelineCountValue{Text: " ls >/tmp/file  "}},
	} {
		t.Run(tc.group, func(t *testing.T) {
			cell := timelineCountCell{timelineCountBucket{start, end}, tc.class, tc.group, tc.value}
			filters := url.Values{"src_endpoint.ip": {"192.0.2.1"}}
			if tc.class == ingest.HTTPActivity {
				filters.Set("http_response.code", "200")
			}
			u, err := url.Parse(cell.link(filters))
			if err != nil {
				t.Fatal(err)
			}
			q := u.Query()
			if u.Path != projectTimelineCountLinesPath || q.Get("start") != "2026-01-02T00:01:00.12Z" ||
				q.Get("end") != "2026-01-02T00:01:00.3Z" || q.Get("series") != tc.value.String() {
				t.Fatalf("incorrect cell URL %s", u)
			}
			q.Set("series", tc.input)
			got, req, err := parseTimelineCountCell(q)
			if err != nil || !got.bucket.Start.Equal(start) || !got.bucket.End.Equal(end) ||
				got.class != tc.class || got.group != tc.group || got.series != tc.value || req.Limit != 0 {
				t.Fatalf("parsed %+v %+v %v", got, req, err)
			}
			if req.Filter.SourceIP != "192.0.2.1" || (tc.class == ingest.HTTPActivity && req.Filter.Code != 200) {
				t.Fatalf("changed exact predicates: %+v", req.Filter)
			}
		})
	}
}

func TestTimelineCountCellRejectsInvalidQuery(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"end", ""}, {"end", "2026-01-02T00:00:00Z"}, {"end", "2026-01-01T00:01:00Z"},
		{"class_uid", "4003"}, {"group", "status_id"}, {"group", "path"},
		{"series", ""}, {"series", "+503"}, {"series", "0503"}, {"series", "600"},
		{"http_response.code", "600"}, {"status_id", "2"}, {"step", "60"}, {"limit", "100"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			q, err := url.ParseQuery(countLinesQuery[1:])
			if err != nil {
				t.Fatal(err)
			}
			q.Set(tc.key, tc.value)
			if _, _, err := parseTimelineCountCell(q); err == nil {
				t.Fatalf("accepted %v", q)
			}
		})
	}
	q, err := url.ParseQuery(countLinesQuery[1:] + "&series=200")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := parseTimelineCountCell(q); err == nil {
		t.Fatal("accepted duplicate series")
	}
	for _, tc := range []struct {
		class        int
		group, input string
	}{
		{ingest.HTTPActivity, "project", "a/b"},
		{ingest.HTTPActivity, timelineCountHTTPMethod, "GET POST"},
		{ingest.HTTPActivity, "src_endpoint.ip", "192.0.2.1/32"},
		{ingest.Authentication, "user.name", "\xff"},
		{ingest.ProcessActivity, "activity_id", "6"},
		{ingest.Authentication, "status_id", "0"},
	} {
		if _, err := parseTimelineCountSeries(tc.class, tc.group, tc.input); err == nil {
			t.Errorf("accepted %s selector %q", tc.group, tc.input)
		}
	}
}

func TestTimelineCountRefusesOversizedLink(t *testing.T) {
	row := countRequestTestRow(1, 503, "/"+strings.Repeat("<", 6<<10))
	a := &countTestSource{events: []EventRow{row}}
	h := newSharedTimelineTestHandler(t, QueryResourceLimits{ScanBytes: 1024, ResponseBytes: 1 << 20, Captures: 1},
		1<<20, 1<<20, a, &countTestSource{}, &countTestSource{})
	query := strings.Replace(countsQuery, "group=project", "group=http_request.url.path", 1)
	out := sharedTimelineTestGet(t, h, projectTimelineCountsPath+query, "reader")
	assertQueryRejection(t, out, http.StatusServiceUnavailable, "query response capacity exhausted")
	assertSharedTimelineDrained(t, h)
}

func TestTimelineCountLinesOrderAndScope(t *testing.T) {
	row := func(second int, line string) EventRow {
		r := countRequestTestRow(second, 503, "/items")
		r.Raw.Line = line
		return r
	}
	dup := row(60, "first & <dup> café  ")
	a := &countTestSource{events: []EventRow{dup, dup, row(60, "second"), row(61, "outside")}}
	b := &countTestSource{events: []EventRow{row(59, "earlier"), row(60, "third")}}
	c := &countTestSource{events: []EventRow{row(60, "private")}}
	h := newSharedTimelineTestHandler(t, QueryResourceLimits{ScanBytes: 1 << 10, ResponseBytes: 1 << 20, Captures: 1},
		1<<20, 1<<20, a, b, c)
	out := sharedTimelineTestGet(t, h, projectTimelineCountLinesPath+countLinesQuery, "reader")
	body := out.Body.String()
	if out.Code != http.StatusOK || strings.Contains(body, "private") || strings.Contains(body, "outside") ||
		a.opens != 1 || b.opens != 1 || c.opens != 0 {
		t.Fatalf("unexpected field scan %d: %s; opens %d/%d/%d", out.Code, body, a.opens, b.opens, c.opens)
	}
	for _, raw := range []string{"earlier", "first &amp; &lt;dup&gt; café  ", "first &amp; &lt;dup&gt; café  ", "second", "third"} {
		_, tail, found := strings.Cut(body, "<pre>"+raw+"</pre>")
		if !found {
			t.Fatalf("missing ordered line %q in %s", raw, body)
		}
		body = tail
	}
	if strings.Count(out.Body.String(), "<pre>") != 5 {
		t.Fatal("incorrect number of rendered rows")
	}

	project := strings.Replace(countLinesQuery, "group=http_response.code&series=503", "group=project&series=b", 1)
	out = sharedTimelineTestGet(t, h, projectTimelineCountLinesPath+project, "reader")
	if out.Code != http.StatusOK || strings.Count(out.Body.String(), `<article data-project="b">`) != 2 || a.opens != 1 || b.opens != 2 {
		t.Fatalf("unexpected project scan %d: %s; opens %d/%d", out.Code, out.Body, a.opens, b.opens)
	}
	out = sharedTimelineTestGet(t, h, projectTimelineCountLinesPath+countLinesQuery+"&http_response.code=200", "reader")
	if out.Code != http.StatusOK || !strings.Contains(out.Body.String(), "No matching lines.") || strings.Contains(out.Body.String(), "<article") {
		t.Fatalf("contradictory selection should be empty: %d %s", out.Code, out.Body)
	}
	assertSharedTimelineDrained(t, h)
}

func TestTimelineCountLinesRefusesAtomically(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		max, status   int
		work, memory  uint64
		closeErr      error
	}{
		{"exhaustion", "query work budget exhausted", 1 << 20, 503, 75, 1 << 20, nil},
		{"HTML cap", "query response capacity exhausted", 700, 503, 1 << 20, 1 << 20, nil},
		{"response pool", "query response capacity exhausted", 1 << 20, 503, 1 << 20, 6500, nil},
		{"release failure", "query failed", 1 << 20, 500, 1 << 20, 1 << 20, errors.New("fixture close failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := countRequestTestRow(2, 503, "/items")
			row.Raw.Line = "first matching raw line"
			a := &countTestSource{events: []EventRow{row}}
			b := &countTestSource{events: []EventRow{row}, closeErr: tc.closeErr}
			h := newSharedTimelineTestHandler(t, QueryResourceLimits{ScanBytes: 1024, ResponseBytes: tc.memory, Captures: 1},
				tc.max, tc.work, a, b, &countTestSource{})
			out := sharedTimelineTestGet(t, h, projectTimelineCountLinesPath+countLinesQuery, "reader")
			assertQueryRejection(t, out, tc.status, tc.message)
			if a.opens != 1 || a.closes != 1 || b.opens != 1 || b.closes != 1 {
				t.Fatalf("unbalanced captures %d/%d %d/%d", a.opens, a.closes, b.opens, b.closes)
			}
			assertSharedTimelineDrained(t, h)
		})
	}
}

func TestTimelineCountLinesCancellationReleasesAdmission(t *testing.T) {
	gate := newResourceTestGate(t)
	defer gate.unblock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a := &countTestSource{events: []EventRow{countRequestTestRow(1, 503, "/a")}}
	b := &countTestSource{scan: func(work *store.QueryWork) error {
		gate.wait(ctx)
		return work.Charge()
	}}
	h := newSharedTimelineTestHandler(t, QueryResourceLimits{Captures: 1, ScanBytes: 1024, ResponseBytes: 1 << 20},
		1<<20, 1<<20, a, b, &countTestSource{})
	path := projectTimelineCountLinesPath + countLinesQuery
	out := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(out, sharedTimelineTestRequest(ctx, http.MethodGet, path, "reader"))
	}()
	waitForAdmission(t, gate.entered, "second event capture")
	assertQueryRejection(t, sharedTimelineTestGet(t, h, path, "reader"), 503, "query capacity exhausted")
	cancel()
	waitForAdmission(t, done, "canceled count lines scan")
	assertQueryRejection(t, out, http.StatusRequestTimeout, "request cancelled")
	if a.closes != 1 || b.closes != 1 {
		t.Fatalf("unbalanced captures %d/%d %d/%d", a.opens, a.closes, b.opens, b.closes)
	}
	assertSharedTimelineDrained(t, h)
}
