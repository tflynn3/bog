package httpapi

import (
	"context"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
)

func TestTimelineWindowAndContext(t *testing.T) {
	s := &store.Store{}
	// Equal timestamps exercise the append order and unfiltered context.
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rows := make([]store.Row, 0, 203)
	for i := 0; i < 101; i++ {
		rows = append(rows, store.Row{TS: ts, Line: "user=alice <match>"}, store.Row{TS: ts, Line: "neighbor"})
	}
	s.Publish(rows)
	a := New(s, nil)
	req := httptest.NewRequest("GET", "/timeline?start=2026-01-02T00%3A00%3A00Z&key=user&value=alice", nil)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if strings.Count(body, "data-row-id=") != 100 || strings.Count(body, `<th scope="row">Match</th>`) != 100 ||
		!strings.Contains(body, "Older matches omitted") || !strings.Contains(body, "neighbor") || !strings.Contains(body, "&lt;match&gt;") {
		t.Fatalf("unexpected timeline: %s", body)
	}
}

func TestTimelineUnfilteredContextAcrossPages(t *testing.T) {
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rows := make([]store.Row, 258)
	for i := range rows {
		rows[i] = store.Row{TS: ts, Line: fmt.Sprintf("unfiltered <row-%d>", i)}
	}
	// One match ends a source page, and the other starts a source page.
	rows[127].Line = "user=ana <end-of-page>"
	rows[256].Line = "user=ana <start-of-page>"
	s := &store.Store{}
	s.Publish(rows)
	a := NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?start=2026-01-02T00:00:00Z&key=user&value=ana", nil))
	matches := strings.Split(w.Body.String(), "data-row-id=")[1:]
	if w.Code != http.StatusOK || len(matches) != 2 {
		t.Fatalf("expected two matches, status %d: %s", w.Code, w.Body.String())
	}
	for i, match := range []int{127, 256} {
		_, context, ok := strings.Cut(matches[i], `<table class="timeline-raw"`)
		if !ok {
			t.Fatalf("match %d: missing raw lines table", match)
		}
		raw := strings.Split(context, "<pre>")[1:]
		if len(raw) != 3 || strings.Count(matches[i], "<pre>") != len(raw) {
			t.Fatalf("match %d: expected three raw rows: %s", match, matches[i])
		}
		for offset, block := range raw {
			want := html.EscapeString(rows[match+offset-1].Line) + "</pre>"
			if !strings.HasPrefix(block, want) {
				t.Errorf("match %d, raw row %d: expected %s, got %s", match, offset, want, block)
			}
		}
	}
}

func TestTimelineMatchRenderedOnce(t *testing.T) {
	const prefix = "user=ana "
	chunkBoundary := prefix + strings.Repeat("a", timelineRawChunkBytes-len(prefix)-1)
	for _, tc := range []struct {
		name, line, escaped string
	}{
		{"literal HTML", "user=ana <script>\"a&b\"</script>", "user=ana &lt;script&gt;&#34;a&amp;b&#34;&lt;/script&gt;"},
		{"leading newline and carriage return", "\nuser=ana \r\n", "\n\nuser=ana &#13;\n"},
		{"surrounding whitespace", "  user=ana  \t", "  user=ana  \t"},
		{"UTF-8 and markup across chunks", chunkBoundary + "界<&\r", chunkBoundary + "界&lt;&amp;&#13;"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := time.Date(2026, 1, 2, 0, 0, 1, 0, time.UTC)
			s := &store.Store{}
			s.Publish([]store.Row{
				{TS: ts.Add(-time.Second), Line: "user=anabel"},
				{TS: ts, Line: tc.line},
			})
			w := httptest.NewRecorder()
			New(s, nil).ServeHTTP(w, httptest.NewRequest(http.MethodGet,
				"/timeline?start=2026-01-02T00:00:00Z&key=user&value=ana", nil))
			body := w.Body.String()
			const previous = `<tr class="timeline-context"><th scope="row">Context</th><td><pre>user=anabel</pre></td></tr>`
			match := `<tr><th scope="row">Match</th><td><time datetime="2026-01-02T00:00:01Z">2026-01-02T00:00:01Z</time><pre>` +
				tc.escaped + "</pre>"
			if w.Code != http.StatusOK || strings.Count(body, "data-row-id=") != 1 ||
				strings.Count(body, "<time ") != 1 || strings.Count(body, "<pre>") != 2 ||
				strings.Count(body, `<th scope="row">Match</th>`) != 1 || strings.Count(body, match) != 1 ||
				!strings.Contains(body, previous) || strings.Index(body, previous) >= strings.Index(body, match) {
				t.Fatalf("expected one timestamp and exact escaped match after the context row, status %d: %s", w.Code, body)
			}
		})
	}
}

func TestTimelineEncodedPivot(t *testing.T) {
	const start, end = "2026-01-02T01:00:00+01:00", "2026-01-02T01:00:02+01:00"
	const requestID = `r+&/%?#"界`
	s := &store.Store{}
	s.Publish([]store.Row{{TS: time.Date(2026, 1, 2, 0, 0, 1, 0, time.UTC), Line: "user=ana request_id=" + requestID}})
	a := NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	input := url.Values{"start": {start}, "end": {end}, "key": {"user"}, "value": {"ana"}}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?"+input.Encode(), nil))
	body := w.Body.String()
	want := url.Values{"start": {start}, "end": {end}, "key": {"request"}, "value": {requestID}}
	pivot := "/timeline?" + want.Encode()
	if w.Code != http.StatusOK || !strings.Contains(html.UnescapeString(body), `href="`+pivot+`"`) {
		t.Fatalf("missing encoded pivot %s: status %d: %s", pivot, w.Code, body)
	}
	w = httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, pivot, nil))
	if w.Code != http.StatusOK || strings.Count(w.Body.String(), `<th scope="row">Match</th>`) != 1 {
		t.Fatalf("pivot status %d: %s", w.Code, w.Body.String())
	}
}

func TestTimelineAuditProjection(t *testing.T) {
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	s := &store.Store{}
	s.Publish([]store.Row{
		{TS: ts, Line: `type=USER_CMD msg=audit(1:2): user=ana auid=1000 cmd=6563686f203c773e`},
		{TS: ts, Line: `type=DEL_USER msg=audit(1:3): user=ana auid=1000 msg='acct="Bob" id=1005 addr=2001:db8::7 res=failed'`},
	})
	a := New(s, nil)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?start=2026-01-02T00:00:00Z&key=user&value=ana", nil))
	body := w.Body.String()
	rows := strings.Split(body, "data-row-id=")[1:]
	if w.Code != http.StatusOK || len(rows) != 2 {
		t.Fatalf("expected two audit matches, status %d: %s", w.Code, body)
	}
	for i, fields := range [][]string{
		{"class_uid</dt> <dd>1007", "activity_id</dt> <dd>1", "actor.user.uid</dt> <dd>1000", "process.cmd_line</dt> <dd>echo &lt;w&gt;"},
		{"class_uid</dt> <dd>3001", "activity_id</dt> <dd>6", "actor.user.uid</dt> <dd>1000", "user.uid</dt> <dd>1005",
			"user.name</dt> <dd>Bob", "src_endpoint.ip</dt> <dd>2001:db8::7", "status_id</dt> <dd>2"},
	} {
		for _, field := range fields {
			if !strings.Contains(rows[i], "<dt>"+field+"</dd>") {
				t.Errorf("audit row %d missing %s", i, field)
			}
		}
	}
	if strings.Contains(rows[0], "<dt>src_endpoint.ip</dt>") {
		t.Error("audit row with no source IP exposes an empty field")
	}
}

func TestTimelineCaptureHeldThroughDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := newResourcePageSource()
		source.rows[0].Row.Line = "user=ana"
		limits := DefaultQueryResourceLimits()
		limits.Captures = 1
		a := NewWithPageSourceAndQueryResources(source, nil, DefaultQueryMaxResponseBytes, 2, DefaultQueryWorkBudget, limits)
		closeRetirementTestAPI(t, a)
		const path = "/timeline?start=2025-01-01T00:00:00Z&key=user&value=ana"
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		gate := newResourceTestGate(t)
		writer := &resourceBodyWriter{ResponseRecorder: httptest.NewRecorder(), ctx: ctx, gate: gate}
		done := make(chan struct{})
		go func() {
			defer close(done)
			a.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx))
		}()
		<-gate.entered
		if source.pinned() != 1 || source.releases.Load() != 0 || writer.Header().Get("Content-Length") == "" {
			t.Error("capture was released before the timeline body write")
		}
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		assertQueryRejection(t, w, http.StatusServiceUnavailable, ErrQueryCaptureCapacityExhausted.Error())
		cancel()
		<-done
		resources := a.initResources()
		if source.pinned() != 0 || source.releases.Load() != 1 || resources.response.used != 0 || resources.scan.used != 0 {
			t.Fatal("cancelled timeline delivery retained its capture or byte reservations")
		}
		w = httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "data-row-id=") {
			t.Fatalf("retry status %d: %s", w.Code, w.Body.String())
		}
	})
}

func TestTimelineLargeRollingWindow(t *testing.T) {
	const totalRows = 33_000
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rows := make([]store.Row, totalRows)
	for i := range rows {
		rows[i] = store.Row{TS: ts, Line: "user=alice row=" + strconv.Itoa(i)}
	}
	s := &store.Store{}
	s.Publish(rows)
	a := NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?start=2026-01-02T00:00:00Z&key=user&value=alice", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	rowID := func(ordinal int) string {
		return `data-row-id="` + ts.Format(time.RFC3339Nano) + "/" + strconv.Itoa(ordinal) + `"`
	}
	first, last := strings.Index(body, rowID(totalRows-100)), strings.Index(body, rowID(totalRows-1))
	if strings.Count(body, "data-row-id=") != 100 || first < 0 || first >= last ||
		strings.Contains(body, rowID(totalRows-101)) || !strings.Contains(body, "Older matches omitted") {
		t.Fatal("expected the newest 100 matches in append order with an omission notice")
	}
}

func TestTimelineProjectionCapacityCleanup(t *testing.T) {
	var params strings.Builder
	for i := range 512 {
		fmt.Fprintf(&params, "p%d=v&", i)
	}
	for name, dense := range map[string]string{
		"application identifiers": strings.Repeat("user=bob ", 512),
		"CLF query parameters": `192.0.2.1 - - [02/Jan/2026:00:00:00 +0000] "GET /?` +
			params.String() + `request_id=r-7 HTTP/1.1" 200 1`,
	} {
		t.Run(name, func(t *testing.T) {
			ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
			s := &store.Store{}
			s.Publish([]store.Row{
				{TS: ts, Line: dense},
				{TS: ts.Add(time.Second), Line: "user=alice"},
			})
			limits := DefaultQueryResourceLimits()
			limits.ResponseBytes = 24 << 10
			limits.Captures = 1
			a := NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, limits)
			closeRetirementTestAPI(t, a)
			w := httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?start=2026-01-02T00:00:00Z&end=2026-01-02T00:00:01Z&key=user&value=alice", nil))
			assertQueryRejection(t, w, http.StatusServiceUnavailable, ErrQueryResponseCapacityExhausted.Error())
			resources := a.initResources()
			if resources.response.used != 0 || resources.scan.used != 0 || len(a.captures.live) != 0 || len(a.legacy.views) != 0 {
				t.Fatal("projection refusal left a reservation or capture live")
			}
			w = httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?start=2026-01-02T00:00:01Z&key=user&value=alice", nil))
			if w.Code != http.StatusOK || strings.Count(w.Body.String(), "data-row-id=") != 1 {
				t.Fatalf("retry status %d: %s", w.Code, w.Body.String())
			}
		})
	}
}

func TestTimelineEncodedCapacityCleanup(t *testing.T) {
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	s := &store.Store{}
	s.Publish([]store.Row{{TS: ts, Line: "user=ana " + strings.Repeat("&", 32<<10)}})
	limits := DefaultQueryResourceLimits()
	limits.Captures = 1
	for _, tc := range []struct {
		name          string
		bodyLimit     int
		responseBytes uint64
	}{
		{"encoded output cap", 128 << 10, limits.ResponseBytes},
		{"aggregate response capacity", DefaultQueryMaxResponseBytes, 256 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := limits
			limits.ResponseBytes = tc.responseBytes
			a := NewWithQueryResources(s, nil, tc.bodyLimit, 1, DefaultQueryWorkBudget, limits)
			closeRetirementTestAPI(t, a)
			const path = "/timeline?start=2026-01-02T00:00:00Z&key=user&value="
			w := httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path+"ana", nil))
			assertQueryRejection(t, w, http.StatusServiceUnavailable, ErrQueryResponseCapacityExhausted.Error())
			resources := a.initResources()
			if resources.response.used != 0 || resources.scan.used != 0 || len(a.captures.live) != 0 || len(a.legacy.views) != 0 {
				t.Fatal("render refusal left a reservation or capture live")
			}
			w = httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path+"lee", nil))
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "No matches") {
				t.Fatalf("retry status %d: %s", w.Code, w.Body.String())
			}
		})
	}
}

func TestTimelineBufferChargesBothAllocationsOnGrowth(t *testing.T) {
	budget := queryByteBudget{limit: 11, err: ErrQueryResponseCapacityExhausted}
	memory := queryReservation{budget: &budget}
	defer memory.release()
	buf := timelineBuffer{limit: 16, memory: &memory}
	if n, err := buf.Write([]byte("1234")); n != 4 || err != nil {
		t.Fatalf("initial write = %d, %v", n, err)
	}
	if n, err := buf.Write([]byte("56")); n != 0 || err != ErrQueryResponseCapacityExhausted {
		t.Fatalf("growth under an 11-byte limit = %d, %v", n, err)
	}
	if got := string(buf.data); got != "1234" || budget.used != 4 {
		t.Fatalf("failed growth left data %q with %d reserved bytes", got, budget.used)
	}
	budget.limit = 12
	if n, err := buf.Write([]byte("56")); n != 2 || err != nil {
		t.Fatalf("growth under a 12-byte limit = %d, %v", n, err)
	}
	if got := string(buf.data); got != "123456" || budget.used != 8 {
		t.Fatalf("successful growth left data %q with %d reserved bytes", got, budget.used)
	}
}

type timelineWorkCounter struct {
	bytes int
	work  uint64
}

func (w *timelineWorkCounter) Write(p []byte) (int, error) {
	w.bytes += len(p)
	w.work += queryDeliveryWork(len(p))
	return len(p), nil
}

func TestTimelineReservesDeliveryBeforeHeaders(t *testing.T) {
	v := timelineView{}
	var encoded timelineWorkCounter
	if err := timelineTemplate.Execute(&encoded, v); err != nil {
		t.Fatal(err)
	}
	a := newAPI(nil, nil, DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget)
	for _, tc := range []struct {
		name   string
		budget uint64
		fits   bool
	}{
		{"preparation only", encoded.work, false},
		{"including delivery", encoded.work + queryDeliveryWork(encoded.bytes), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory := queryReservation{budget: &a.initResources().response}
			defer memory.release()
			w := httptest.NewRecorder()
			a.renderTimeline(w, v, &memory, store.NewQueryWork(t.Context(), tc.budget))
			if !tc.fits {
				assertQueryRejection(t, w, http.StatusServiceUnavailable, store.ErrQueryWorkExhausted.Error())
				return
			}
			if w.Code != http.StatusOK || w.Header().Get("Content-Length") != strconv.Itoa(encoded.bytes) ||
				w.Body.Len() != encoded.bytes {
				t.Fatalf("unexpected response: status %d, headers %v, size %d", w.Code, w.Header(), w.Body.Len())
			}
		})
	}
}

func TestProjectTimelineRendering(t *testing.T) {
	s := &store.Store{}
	s.Publish([]store.Row{{TS: time.Date(2026, 1, 2, 0, 0, 1, 0, time.UTC), Line: "user=ana request=r1 <raw>"}})
	a := New(s, nil)
	ctx := context.WithValue(t.Context(), projectCursorScopeKey{}, projectCursorScope{account: "reader", project: "a"})
	for _, query := range []string{"", "?start=2026-01-02T00:00:00Z&key=user&value=ana"} {
		req := httptest.NewRequest(http.MethodGet, "/timeline"+query, nil).WithContext(ctx)
		w := httptest.NewRecorder()
		a.ServeHTTP(w, req)
		body := w.Body.String()
		for _, want := range []string{`data-project-prefix="/projects/a"`, `href="/projects/a/"`, `action="/projects/a/timeline"`} {
			if !strings.Contains(body, want) {
				t.Errorf("%s missing %q", query, want)
			}
		}
		if w.Code != http.StatusOK || strings.Contains(body, `id="timeline-report-form"`) || strings.Contains(body, "Include in report") {
			t.Fatalf("unexpected page: %d %s", w.Code, body)
		}
		if query != "" && (!strings.Contains(body, "/projects/a/timeline?") || !strings.Contains(body, "&lt;raw&gt;")) {
			t.Errorf("missing project pivot or escaped raw text: %s", body)
		}
	}
}
