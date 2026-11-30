package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/store"
	"bog/internal/streampolicy"
)

const reportTestStart = "2026-01-02T00:00:00Z"

var (
	reportTestCheckbox = regexp.MustCompile(`type="checkbox" name="row" value="([0-9a-f]{64})"`)
	reportTestHidden   = regexp.MustCompile(`<input type="hidden" name="([^"]+)" value="([^"]*)">`)
)

func reportTestFields(form string) url.Values {
	fields := url.Values{}
	for _, input := range reportTestHidden.FindAllStringSubmatch(form, -1) {
		fields.Add(input[1], html.UnescapeString(input[2]))
	}
	return fields
}

func reportTestForm(rows ...string) url.Values {
	return url.Values{"start": {reportTestStart}, "end": {""}, "key": {"user"}, "value": {"ana"}, "row": rows}
}

func reportTestRequest(ctx context.Context, form url.Values) *http.Request {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/timeline/report", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func reportTestIDs(t *testing.T, a *API, filter url.Values, want int) []string {
	t.Helper()
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/timeline?"+filter.Encode(), nil))
	_, form, found := strings.Cut(w.Body.String(), `<form id="timeline-report-form" method="post" action="/timeline/report">`)
	form, _, closed := strings.Cut(form, "</form>")
	if w.Code != http.StatusOK || !found || !closed || strings.Contains(form, "<noscript>") {
		t.Fatalf("timeline status %d, expected an ordinary report form: %s", w.Code, w.Body.String())
	}
	got := reportTestFields(form)
	hidden := url.Values{"start": {filter.Get("start")}, "end": {filter.Get("end")}, "key": {filter.Get("key")}, "value": {filter.Get("value")}}
	if got.Encode() != hidden.Encode() {
		t.Fatalf("hidden filter = %v, want %v", got, hidden)
	}
	matches := strings.Split(form, `<tr><th scope="row">Match</th>`)[1:]
	if len(matches) != want || strings.Count(form, `name="row"`) != want {
		t.Fatalf("expected %d matches and %d checkboxes: %s", want, want, form)
	}
	ids := make([]string, want)
	for i, match := range matches {
		row, _, ok := strings.Cut(match, "</tr>")
		input := reportTestCheckbox.FindAllStringSubmatch(row, -1)
		if !ok || len(input) != 1 {
			t.Fatalf("Match %d must have one opaque checkbox: %s", i, row)
		}
		ids[i] = input[0][1]
	}
	return ids
}

func assertReportTestError(t *testing.T, w *httptest.ResponseRecorder, status int, message string) {
	t.Helper()
	if w.Code != status || !strings.Contains(w.Body.String(), message) ||
		w.Header().Get("Content-Disposition") != "" || strings.Contains(w.Body.String(), "<!doctype html>") {
		t.Fatalf("report failure = %d %v %q, want %d with %q and no attachment", w.Code, w.Header(), w.Body.String(), status, message)
	}
}

func TestTimelineReportSnapshotOrderAndContext(t *testing.T) {
	start := watchTestStart
	for _, watch := range []bool{false, true} {
		t.Run(fmt.Sprintf("watch=%t", watch), func(t *testing.T) {
			s := &store.Store{}
			source := &watchTestSource{}
			var a *API
			if watch {
				a = NewWithPageSource(source, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget)
			} else {
				a = NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
			}
			closeRetirementTestAPI(t, a)
			appendRow := func(second int, line string) {
				if watch {
					source.append(second, line)
				} else {
					s.Publish([]store.Row{{TS: start.Add(time.Duration(second) * time.Second), Line: line}})
				}
			}
			last := "  user=ana <script>\"a&b\"</script>\r\n"
			first := "Jan 2 00:00:00 edge sshd[42]: Accepted password for ana from 192.0.2.7 port 4022 ssh2"
			appendRow(1, last)
			appendRow(-1, "outside-start")
			appendRow(0, first)
			appendRow(0, "unfiltered\tneighbor")
			appendRow(2, "outside-end")
			filter := reportTestForm()
			filter.Set("end", start.Add(2*time.Second).Format(time.RFC3339))
			ids := reportTestIDs(t, a, filter, 2)
			appendRow(0, "\nnew <neighbor>") // A new row between displayed matches.
			fresh := reportTestIDs(t, a, filter, 2)
			if ids[0] != fresh[0] || ids[1] != fresh[1] || ids[0] == ids[1] {
				t.Fatalf("row IDs changed on backfill or were reused: %v, %v", ids, fresh)
			}

			filter["row"] = []string{ids[1], ids[0], ids[1]}
			w := httptest.NewRecorder()
			a.ServeHTTP(w, reportTestRequest(t.Context(), filter))
			body := w.Body.String()
			headers := w.Header()
			if w.Code != http.StatusOK || headers.Get("Content-Type") != "text/html; charset=utf-8" ||
				headers.Get("Content-Disposition") != `attachment; filename="incident-report.html"` ||
				headers.Get("Content-Length") != strconv.Itoa(len(body)) {
				t.Fatalf("report = %d %v: %s", w.Code, headers, body)
			}
			articles := strings.Split(body, "<article ")[1:]
			if len(articles) != 2 {
				t.Fatalf("want two distinct matches: %s", body)
			}
			for i, fragments := range [][]string{
				{`<time datetime="2026-01-02T00:00:00Z">2026-01-02T00:00:00Z</time>`,
					"<th scope=\"row\">Match</th><td><pre>" + first + "</pre>",
					"<th scope=\"row\">Next</th><td><pre>unfiltered\tneighbor</pre>",
					"src_endpoint.ip</dt> <dd>192.0.2.7</dd>", "class_uid</dt> <dd>3002</dd>"},
				{`<time datetime="2026-01-02T00:00:01Z">2026-01-02T00:00:01Z</time>`,
					"<th scope=\"row\">Previous</th><td><pre>\n\nnew &lt;neighbor&gt;</pre>",
					"<th scope=\"row\">Match</th><td><pre>  user=ana &lt;script&gt;&#34;a&amp;b&#34;&lt;/script&gt;&#13;\n</pre>"},
			} {
				for _, want := range fragments {
					if !strings.Contains(articles[i], want) {
						t.Errorf("article %d missing %q: %s", i, want, articles[i])
					}
				}
			}
			for _, excluded := range []string{"outside-start", "outside-end", "<script", "<link", "src=", "href="} {
				if strings.Contains(body, excluded) {
					t.Errorf("unexpected %q in offline report", excluded)
				}
			}
			if strings.Contains(articles[0], ">Previous</th>") || strings.Contains(articles[1], ">Next</th>") {
				t.Fatal("report includes a neighbor beyond the search bounds")
			}
			if source.pinned() != 0 || len(a.captures.live) != 0 {
				t.Fatal("report retained a source capture")
			}
		})
	}
}

func TestBoundedProjectTimelineSeparatesMatchesFromContext(t *testing.T) {
	source := &watchTestSource{}
	const (
		first        = "user=ana first"
		second       = "user=ana second"
		timeline     = "/projects/a/timeline"
		report       = timeline + "/report"
		formStart    = `<form id="timeline-report-form" method="post" action="` + report + `">`
		resultsStart = `<section id="timeline-results"`
		owner        = `form="timeline-report-form"`
		timestamp    = `<time datetime="2026-01-02T00:00:01Z">2026-01-02T00:00:01Z</time>`
	)
	source.append(0, "previous <script>")
	source.append(1, first)
	source.append(1, second)
	source.append(2, "next <script>")
	source.append(3, "excluded")
	a := NewWithPageSource(source, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget)
	closeRetirementTestAPI(t, a)
	scope := ProjectScope("a")
	policy := &streampolicy.Engine{}
	if err := policy.Activate(streampolicy.Revision{
		Number:  1,
		Streams: []streampolicy.StreamPolicy{{Scope: scope}},
		Grants: []streampolicy.Grant{
			{Principal: "reader", Scope: scope, Query: true},
			{Principal: "analyst", Scope: scope, Query: true, Export: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	password := sha256.Sum256([]byte("fixture"))
	handler := NewProjectHandler(policy, map[string][32]byte{"reader": password, "analyst": password},
		map[string]ProjectHandlers{"a": {API: a}})

	for _, account := range []string{"reader", "analyst"} {
		t.Run(account, func(t *testing.T) {
			canExport := account == "analyst"
			filter := reportTestForm()
			filter.Set("end", watchTestStart.Add(3*time.Second).Format(time.RFC3339))
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, timeline+"?"+filter.Encode(), nil)
			req.SetBasicAuth(account, "fixture")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			body := w.Body.String()
			before, results, found := strings.Cut(body, resultsStart)
			results, _, closed := strings.Cut(results, "</section>")
			articles := strings.Split(results, "<article ")[1:]
			if w.Code != http.StatusOK || !found || !closed || len(articles) != 2 ||
				strings.Contains(body, "<script>") || strings.Contains(body, "excluded") {
				t.Fatalf("unexpected bounded timeline: %d %s", w.Code, body)
			}
			var fields url.Values
			if canExport {
				_, form, found := strings.Cut(before, formStart)
				form, _, closed := strings.Cut(form, "</form>")
				if !found || !closed || strings.Contains(form, owner) || strings.Count(body, `name="row"`) != len(articles) ||
					!strings.Contains(results, `<button type="submit" `+owner+`>Download incident report</button>`) {
					t.Fatalf("expected a separate report form and form-owned result controls: %s", body)
				}
				fields = reportTestFields(form)
				if fields.Encode() != filter.Encode() {
					t.Fatalf("advertised filters = %v, want %v", fields, filter)
				}
			} else if strings.Contains(body, formStart) || strings.Contains(body, `name="row"`) || strings.Contains(body, "Download incident report") {
				t.Fatalf("search-only timeline advertises report controls: %s", body)
			}
			var selection string
			for i, want := range []struct {
				line, previous, next string
			}{
				{first, "previous &lt;script&gt;", second},
				{second, first, "next &lt;script&gt;"},
			} {
				article, adjacent, found := strings.Cut(articles[i], "</article>")
				if !found || strings.Count(article, "<pre>") != 1 ||
					!strings.Contains(article, `<th scope="row">Match</th><td>`+timestamp+`<pre>`+want.line+`</pre></td>`) {
					t.Fatalf("article %d does not identify one exact match: %s", i, article)
				}
				pos := PagePosition("2026-01-02T00:00:01Z/" + strconv.Itoa(i+1))
				if !strings.HasPrefix(article, `data-row-id="`+string(pos)+`"`) {
					t.Fatalf("article %d has an unexpected stable ID: %s", i, article)
				}
				if canExport {
					inputs := reportTestCheckbox.FindAllStringSubmatch(article, -1)
					if len(inputs) != 1 || inputs[0][1] != timelineReportRowID(pos) ||
						!strings.Contains(article, inputs[0][0]+` `+owner+`>`) {
						t.Fatalf("article %d has incorrect report ownership or selection: %s", i, article)
					}
					selection = inputs[0][1]
				}
				previous := strings.Index(adjacent, `<th scope="row">Previous</th><td><pre>`+want.previous+`</pre>`)
				next := strings.Index(adjacent, `<th scope="row">Next</th><td><pre>`+want.next+`</pre>`)
				if previous < 0 || next <= previous {
					t.Fatalf("article %d has incorrect adjacent context: %s", i, adjacent)
				}
			}
			if canExport {
				fields.Set("row", selection)
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, report, strings.NewReader(fields.Encode()))
				req.SetBasicAuth(account, "fixture")
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				body := w.Body.String()
				if w.Code != http.StatusOK || w.Header().Get("Content-Disposition") != `attachment; filename="incident-report.html"` ||
					strings.Count(body, `<th scope="row">Match</th>`) != 1 ||
					!strings.Contains(body, `<th scope="row">Match</th><td><pre>`+second+`</pre>`) {
					t.Fatalf("unexpected report for the selected second match: %d %v %s", w.Code, w.Header(), body)
				}
			}
		})
	}
}

func TestTimelineReportStaleWindow(t *testing.T) {
	s := &store.Store{}
	for i := range timelineMatchLimit {
		s.Publish([]store.Row{{TS: watchTestStart, Line: fmt.Sprintf("user=ana row=%03d", i)}})
	}
	a := NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	ids := reportTestIDs(t, a, reportTestForm(), timelineMatchLimit)

	w := httptest.NewRecorder()
	selected := slices.Clone(ids)
	slices.Reverse(selected)
	a.ServeHTTP(w, reportTestRequest(t.Context(), reportTestForm(selected...)))
	matches := strings.Split(w.Body.String(), `<th scope="row">Match</th><td><pre>`)[1:]
	if w.Code != http.StatusOK || len(matches) != timelineMatchLimit {
		t.Fatalf("selecting the whole window returned %d with %d matches: %s", w.Code, len(matches), w.Body.String())
	}
	for i, match := range matches {
		if !strings.HasPrefix(match, fmt.Sprintf("user=ana row=%03d</pre>", i)) {
			t.Fatalf("tied timestamp, report match %d out of append order: %s", i, match)
		}
	}

	s.Publish([]store.Row{{TS: watchTestStart, Line: "user=ana row=100"}})
	for _, missing := range []string{ids[0], "unknown-id"} {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, reportTestRequest(t.Context(), reportTestForm(ids[1], missing)))
		assertReportTestError(t, w, http.StatusConflict, "fresh selection")
		assertReportTestDrained(t, a)
	}
	w = httptest.NewRecorder()
	a.ServeHTTP(w, reportTestRequest(t.Context(), reportTestForm(ids[1])))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "<pre>user=ana row=001</pre>") {
		t.Fatalf("surviving row = %d: %s", w.Code, w.Body.String())
	}
	assertReportTestDrained(t, a)
}

func TestTimelineReportRawPayload(t *testing.T) {
	// Start a UTF-8 rune at the end of the first payload chunk.
	const prefix = "\nuser=ana "
	const chunkBytes = timelineRawChunkBytes - timelineRawChunkBytes%3
	match := prefix + strings.Repeat("x", chunkBytes-1-len(prefix)) + "界\x00</script>&\r\n🦉"
	previous := "\ufeffprevious\x00<em>rétry</em>\r\n"
	next := "\nnext\x00<a href='https://example.invalid/'>界</a>\r\n"
	s := &store.Store{}
	s.Publish([]store.Row{
		{TS: watchTestStart, Line: previous},
		{TS: watchTestStart, Line: match},
		{TS: watchTestStart, Line: next},
	})
	a := NewWithQueryResources(s, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
	closeRetirementTestAPI(t, a)
	ids := reportTestIDs(t, a, reportTestForm(), 1)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, reportTestRequest(t.Context(), reportTestForm(ids...)))
	body := w.Body.String()
	if w.Code != http.StatusOK || w.Header().Get("Content-Disposition") != `attachment; filename="incident-report.html"` {
		t.Fatalf("report = %d %v: %s", w.Code, w.Header(), body)
	}
	for _, raw := range []struct{ label, line string }{{"Previous", previous}, {"Match", match}, {"Next", next}} {
		prefix := raw.label + `</th><td><pre data-raw-line="`
		_, payload, found := strings.Cut(body, prefix)
		payload, _, closed := strings.Cut(payload, `"></pre>`)
		decoded, err := base64.URLEncoding.DecodeString(payload)
		if !found || !closed || err != nil || string(decoded) != raw.line {
			t.Errorf("%s payload did not preserve %d raw bytes (decoded %d bytes, error %v)", raw.label, len(raw.line), len(decoded), err)
		}
	}
	if strings.Count(body, "<script>") != 1 || strings.ContainsAny(body, "\x00\r") ||
		strings.Contains(body, "example.invalid") || strings.Contains(body, "<em>") {
		t.Fatal("expected one static restoration script and no raw payload markup")
	}
	assertReportTestDrained(t, a)
}

func TestTimelineReportPayloadAdmission(t *testing.T) {
	line := "user=ana " + strings.Repeat("界\x00", 4<<10)
	view := timelineView{Rows: []timelineRow{{Row: store.Row{TS: watchTestStart, Line: line}}}}
	var rendered timelineWorkCounter
	if err := timelineReportTemplate.Execute(&rendered, timelineReportView{view, true}); err != nil {
		t.Fatal(err)
	}
	inputWork := 3*queryDeliveryWork(len(line)) + 1 + cursorBlockWork(0)
	for _, tc := range []struct {
		name         string
		byteLimit    int
		scratchLimit uint64
		work         uint64
		want         error
	}{
		{"payload scan and encoding", rendered.bytes, 1 << 20, inputWork - 1, store.ErrQueryWorkExhausted},
		{"encoding scratch", rendered.bytes, 2048, DefaultQueryWorkBudget, ErrQueryResponseCapacityExhausted},
		{"encoded output", 8 << 10, 1 << 20, DefaultQueryWorkBudget, ErrQueryResponseCapacityExhausted},
		{"delivery", rendered.bytes, 1 << 20, inputWork + rendered.work + queryDeliveryWork(rendered.bytes) - 1, store.ErrQueryWorkExhausted},
		{"admitted", rendered.bytes, 1 << 20, inputWork + rendered.work + queryDeliveryWork(rendered.bytes), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPI(nil, nil, tc.byteLimit, tc.work)
			budget := queryByteBudget{limit: tc.scratchLimit, err: ErrQueryResponseCapacityExhausted}
			memory := queryReservation{budget: &budget}
			body, err := a.prepareTimelineHTML(timelineReportTemplate, view, &memory, store.NewQueryWork(t.Context(), tc.work))
			if !errors.Is(err, tc.want) {
				t.Fatalf("render error = %v, want %v", err, tc.want)
			}
			if tc.want != nil && body != nil || tc.want == nil && len(body) != rendered.bytes {
				t.Fatalf("render returned %d bytes with error %v", len(body), err)
			}
			memory.release()
			if budget.used != 0 {
				t.Fatalf("render retained %d reserved bytes", budget.used)
			}
		})
	}
}

func TestTimelineReportFormValidation(t *testing.T) {
	const formType = "application/x-www-form-urlencoded"
	valid := reportTestForm("a").Encode()
	tooMany := reportTestForm()
	tooMany["row"] = make([]string, timelineMatchLimit+1)
	delete(tooMany, "end")
	a := NewWithQueryResources(&store.Store{}, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget, QueryResourceLimits{})
	closeRetirementTestAPI(t, a) // No storage resources are needed to reject any of these forms.
	for _, tc := range []struct {
		name, body, contentType string
		status                  int
		message                 string
	}{
		{"empty body", "", "", 400, "select at least one"},
		{"empty selection", reportTestForm().Encode(), formType, 400, "select at least one"},
		{"empty token", reportTestForm("").Encode(), formType, 400, "invalid selected row"},
		{"token size", reportTestForm(strings.Repeat("a", timelineReportMaxID+1)).Encode(), formType, 400, "invalid selected row"},
		{"token encoding", valid + "&row=%ff", formType, 400, "invalid selected row"},
		{"row count", tooMany.Encode(), formType, 400, "too many selected timeline entries"},
		{"total field count", tooMany.Encode() + "&end=&unexpected=1", formType, 400, "too many report form fields"},
		{"malformed escape", valid + "&row=%q0", formType, 400, "invalid report form"},
		{"unknown field", valid + "&unexpected=1", formType, 400, "invalid parameter"},
		{"no filter", "row=a", formType, 400, "invalid filter"},
		{"no start", "key=user&value=ana&row=a", formType, 400, "invalid start"},
		{"bad end", "start=" + reportTestStart + "&end=bad&key=user&value=ana&row=a", formType, 400, "invalid end"},
		{"inverted bounds", "start=" + reportTestStart + "&end=2026-01-01T00:00:00Z&key=user&value=ana&row=a", formType, 400, "invalid range"},
		{"unknown key", "start=" + reportTestStart + "&key=other&value=ana&row=a", formType, 400, "invalid filter"},
		{"non-UTF-8 value", "start=" + reportTestStart + "&key=user&value=%ff&row=a", formType, 400, "invalid filter"},
		{"wrong media type", valid, "application/json", 415, "URL-encoded"},
		{"body size", strings.Repeat("x", timelineReportMaxBody+1), formType, 413, "report form too large"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/timeline/report?"+valid, strings.NewReader(tc.body))
			r.ContentLength = -1 // The body cap applies even to streamed requests.
			r.Header.Set("Content-Type", tc.contentType)
			w := httptest.NewRecorder()
			a.ServeHTTP(w, r)
			assertReportTestError(t, w, tc.status, tc.message)
			assertReportTestDrained(t, a)
		})
	}
	for _, field := range []string{"start", "end", "key", "value"} {
		t.Run("repeated "+field, func(t *testing.T) {
			filter := reportTestForm("a")
			filter.Add(field, filter.Get(field))
			w := httptest.NewRecorder()
			a.ServeHTTP(w, reportTestRequest(t.Context(), filter))
			assertReportTestError(t, w, http.StatusBadRequest, "invalid "+field+": must appear only once")
		})
	}
}

func TestTimelineReportBudgetCleanup(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		responseCap   int
		work          uint64
		limit         func(*QueryResourceLimits)
	}{
		{"work", store.ErrQueryWorkExhausted.Error(), DefaultQueryMaxResponseBytes, 1, nil},
		{"encoding", ErrQueryResponseCapacityExhausted.Error(), 512, DefaultQueryWorkBudget, nil},
		{"response reservation", ErrQueryResponseCapacityExhausted.Error(), DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget,
			func(l *QueryResourceLimits) { l.ResponseBytes = 1024 }},
		{"scan reservation", ErrQueryScanCapacityExhausted.Error(), DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget,
			func(l *QueryResourceLimits) { l.ScanBytes = 1 }},
		{"capture reservation", ErrQueryCaptureCapacityExhausted.Error(), DefaultQueryMaxResponseBytes, DefaultQueryWorkBudget,
			func(l *QueryResourceLimits) { l.Captures = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &store.Store{}
			s.Publish([]store.Row{{TS: watchTestStart, Line: "user=ana"}})
			limits := DefaultQueryResourceLimits()
			if tc.limit != nil {
				tc.limit(&limits)
			}
			a := NewWithQueryResources(s, nil, tc.responseCap, 1, tc.work, limits)
			closeRetirementTestAPI(t, a)
			form := reportTestForm(timelineReportRowID(legacyPosition(store.TailPosition{Time: watchTestStart, Ordinal: 0})))
			w := httptest.NewRecorder()
			a.ServeHTTP(w, reportTestRequest(t.Context(), form))
			assertReportTestError(t, w, http.StatusServiceUnavailable, tc.message)
			assertReportTestDrained(t, a)
		})
	}
}

func TestTimelineReportDeliveryHoldsQueryAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &watchTestSource{}
		source.append(0, "user=ana")
		a := NewWithPageSource(source, nil, DefaultQueryMaxResponseBytes, 1, DefaultQueryWorkBudget)
		closeRetirementTestAPI(t, a)
		id := timelineReportRowID(PagePosition(reportTestStart + "/0"))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		gate := newResourceTestGate(t)
		w := &resourceBodyWriter{ResponseRecorder: httptest.NewRecorder(), ctx: ctx, gate: gate}
		done := make(chan struct{})
		go func() {
			defer close(done)
			a.ServeHTTP(w, reportTestRequest(ctx, reportTestForm(id)))
		}()
		<-gate.entered
		if source.pinned() != 1 || w.Header().Get("Content-Disposition") == "" {
			t.Error("report did not hold its capture and attachment metadata through delivery")
		}
		busy := httptest.NewRecorder()
		a.ServeHTTP(busy, httptest.NewRequest(http.MethodGet, "/timeline", nil))
		assertReportTestError(t, busy, http.StatusServiceUnavailable, "query capacity exhausted")
		cancel()
		<-done
		if source.pinned() != 0 {
			t.Fatal("cancelled delivery retained its source capture")
		}
		assertReportTestDrained(t, a)
		retry := httptest.NewRecorder()
		a.ServeHTTP(retry, reportTestRequest(t.Context(), reportTestForm(id)))
		if retry.Code != http.StatusOK {
			t.Fatalf("retry: %d %s", retry.Code, retry.Body.String())
		}
		assertReportTestDrained(t, a)
	})
}

func assertReportTestDrained(t *testing.T, a *API) {
	t.Helper()
	resources := a.initResources()
	if resources.response.used != 0 || resources.scan.used != 0 || len(a.captures.live) != 0 ||
		a.captures.queries != 0 || a.legacy != nil && len(a.legacy.views) != 0 {
		t.Fatal("report retained a capture or byte reservation")
	}
}

type reportFailingReader struct{}

func (reportFailingReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestTimelineReportBodyReadFailure(t *testing.T) {
	a := New(&store.Store{}, nil)
	r := httptest.NewRequest(http.MethodPost, "/timeline/report", reportFailingReader{})
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	assertReportTestError(t, w, http.StatusBadRequest, "incomplete report form")
}
