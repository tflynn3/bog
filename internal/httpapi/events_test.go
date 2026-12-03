package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestParseEvents(t *testing.T) {
	base := "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T01:00:00%2B01:00"
	for _, tt := range []struct {
		name, query string
		want        ingest.EventFilter
		limit       int
	}{
		{"class only", "&class_uid=3002", ingest.EventFilter{ClassUID: ingest.Authentication}, 500},
		{"authentication", "&class_uid=3002&user.name=A%2BB&status_id=2&limit=1000", ingest.EventFilter{ClassUID: ingest.Authentication, User: "A+B", Status: 2}, 1000},
		{"HTTP", "&class_uid=4002&http_request.url.path=%2Fa%252Fb&http_response.code=404&limit=1", ingest.EventFilter{ClassUID: ingest.HTTPActivity, Path: "/a%2Fb", Code: 404}, 1},
		{"unknown class", "&class_uid=1001", ingest.EventFilter{}, 0},
		{"missing class", "", ingest.EventFilter{}, 0},
		{"foreign filter", "&class_uid=3002&http_response.code=200", ingest.EventFilter{}, 0},
		{"foreign empty filter", "&class_uid=4002&user.name=", ingest.EventFilter{}, 0},
		{"empty text", "&class_uid=3002&user.name=", ingest.EventFilter{}, 0},
		{"invalid status", "&class_uid=3002&status_id=3", ingest.EventFilter{}, 0},
		{"invalid code", "&class_uid=4002&http_response.code=099", ingest.EventFilter{}, 0},
		{"repeated limit", "&class_uid=4002&limit=1&limit=1", ingest.EventFilter{}, 0},
		{"repeated filter", "&class_uid=3002&user.name=ana&user.name=bob", ingest.EventFilter{}, 0},
		{"cursor", "&class_uid=4002&cursor=abc", ingest.EventFilter{}, 0},
		{"invalid percent escape", "&class_uid=4002&http_request.url.path=%zz", ingest.EventFilter{}, 0},
		{"invalid UTF-8", "&class_uid=3002&user.name=%FF", ingest.EventFilter{}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req, err := parseEvents(httptest.NewRequest(http.MethodGet, base+tt.query, nil))
			if tt.limit == 0 {
				if err == nil {
					t.Fatal("accepted invalid event query")
				}
			} else if err != nil || req.Filter.EventFilter != tt.want || req.Limit != tt.limit || !req.Start.Equal(req.End) {
				t.Fatalf("parseEvents = %+v, %v, want %+v and limit %d", req, err, tt.want, tt.limit)
			}
		})
	}
}

func TestParseOCSFPredicates(t *testing.T) {
	const base = "/events?start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"
	for _, tt := range []struct {
		name, query string
		want        ingest.OCSFFilter
	}{
		{"process", "&class_uid=1007&activity_id=1&actor.user.uid=1000&process.cmd_line=echo+%2B%26&status_id=2&src_endpoint.ip=2001:0DB8:0:0::1",
			ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity, Status: 2}, ActivityID: 1, ActorUID: "1000", CommandLine: "echo +&", SourceIP: "2001:db8::1"}},
		{"account", "&class_uid=3001&activity_id=6&actor.user.uid=0&user.uid=1002&user.name=Bob&status_id=1&src_endpoint.ip=192.0.2.10",
			ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.AccountChange, User: "Bob", Status: 1}, ActivityID: 6, ActorUID: "0", UserUID: "1002", SourceIP: "192.0.2.10"}},
		{"legacy auth", "&class_uid=3002&user.name=Ana&src_endpoint.ip=192.0.2.10",
			ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "Ana"}, SourceIP: "192.0.2.10"}},
		{"legacy HTTP", "&class_uid=4002&src_endpoint.ip=192.0.2.10",
			ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.HTTPActivity}, SourceIP: "192.0.2.10"}},
		{"empty IP", "&class_uid=1007&src_endpoint.ip=", ingest.OCSFFilter{}},
		{"malformed IP", "&class_uid=1007&src_endpoint.ip=192.0.2.300", ingest.OCSFFilter{}},
		{"whitespace IP", "&class_uid=1007&src_endpoint.ip=+192.0.2.10", ingest.OCSFFilter{}},
		{"IPv6 with port", "&class_uid=1007&src_endpoint.ip=[2001:db8::1]:22", ingest.OCSFFilter{}},
		{"CIDR", "&class_uid=3001&src_endpoint.ip=192.0.2.0/24", ingest.OCSFFilter{}},
		{"zone", "&class_uid=3002&src_endpoint.ip=fe80::1%25eth0", ingest.OCSFFilter{}},
		{"repeated IP", "&class_uid=4002&src_endpoint.ip=192.0.2.10&src_endpoint.ip=192.0.2.10", ingest.OCSFFilter{}},
		{"repeated actor", "&class_uid=1007&actor.user.uid=1&actor.user.uid=2", ingest.OCSFFilter{}},
		{"process action mismatch", "&class_uid=1007&activity_id=6", ingest.OCSFFilter{}},
		{"unknown account action", "&class_uid=3001&activity_id=9", ingest.OCSFFilter{}},
		{"account command", "&class_uid=3001&process.cmd_line=whoami", ingest.OCSFFilter{}},
		{"process target", "&class_uid=1007&user.uid=1000", ingest.OCSFFilter{}},
		{"legacy actor", "&class_uid=3002&actor.user.uid=0", ingest.OCSFFilter{}},
		{"empty command", "&class_uid=1007&process.cmd_line=", ingest.OCSFFilter{}},
		{"invalid target encoding", "&class_uid=3001&user.name=%FF", ingest.OCSFFilter{}},
		{"HTTP activity filter", "&class_uid=4002&activity_id=1", ingest.OCSFFilter{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req, err := parseEvents(httptest.NewRequest(http.MethodGet, base+tt.query, nil))
			if tt.want.ClassUID == 0 {
				if err == nil {
					t.Fatal("accepted invalid event query")
				}
			} else if err != nil || req.Filter != tt.want {
				t.Fatalf("filter = %+v, %v, want %+v", req.Filter, err, tt.want)
			}
		})
	}
}

func TestAuditEventResponse(t *testing.T) {
	for _, tt := range []struct {
		line, event string
	}{
		{"type=USER_CMD auid=1000 cmd=\"echo <b>&\" res=failed addr=2001:0DB8::2",
			"{\"class_uid\":1007,\"activity_id\":1,\"status_id\":2,\"actor\":{\"user\":{\"uid\":\"1000\"}},\"src_endpoint\":{\"ip\":\"2001:db8::2\"},\"process\":{\"cmd_line\":\"echo <b>&\"}}"},
		{"type=ADD_USER uid=0 auid=1000 id=1234 acct=\"Ana\" res=success addr=?",
			"{\"class_uid\":3001,\"activity_id\":1,\"status_id\":1,\"actor\":{\"user\":{\"uid\":\"1000\"}},\"user\":{\"uid\":\"1234\",\"name\":\"Ana\"}}"},
		{"type=DEL_USER uid=0 auid=4294967295 acct=ana addr=?",
			"{\"class_uid\":3001,\"activity_id\":6,\"user\":{\"name\":\"ana\"}}"},
		{"type=USER_CMD cmd=6563686f20636166c3a9",
			"{\"class_uid\":1007,\"activity_id\":1,\"process\":{\"cmd_line\":\"echo café\"}}"},
	} {
		t.Run(tt.line, func(t *testing.T) {
			e, ok := ingest.ProjectEvent(tt.line)
			if !ok {
				t.Fatal("event did not project")
			}
			raw := store.Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 987, time.UTC), Line: tt.line}
			source := &testEventSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}}
			source.scan = func(_ *store.QueryWork, visit func(EventRow) error) error {
				return visit(EventRow{Raw: raw, Event: e})
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 1024, 1, 4096, DefaultQueryResourceLimits())
			defer func() {
				if err := a.Close(t.Context()); err != nil {
					t.Error(err)
				}
			}()
			out := httptest.NewRecorder()
			path := strings.Replace(testAuthenticationURL, "class_uid=3002", "class_uid="+strconv.Itoa(e.ClassUID), 1)
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, path, nil))
			if out.Code != http.StatusOK || out.Header().Get("Content-Length") != strconv.Itoa(out.Body.Len()) ||
				!strings.HasSuffix(out.Body.String(), "\n") {
				t.Fatalf("events = %d %v %q", out.Code, out.Header(), out.Body)
			}
			var got struct {
				store.Row
				Event map[string]any
			}
			var want map[string]any
			if err := json.Unmarshal(out.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(tt.event), &want); err != nil {
				t.Fatal(err)
			}
			if got.Row != raw || !reflect.DeepEqual(got.Event, want) {
				t.Fatalf("row = %+v, want %+v with %s", got, raw, tt.event)
			}
		})
	}
}

type testEventSource struct {
	*legacyPageSource
	opened  int
	closed  int
	openErr error
	scan    func(*store.QueryWork, func(EventRow) error) error
}

func (*testEventSource) EventScanBytes(EventRequest) uint64 { return 1 }

func (s *testEventSource) OpenEvents(context.Context, EventRequest, *store.QueryWork) (EventCapture, error) {
	s.opened++
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s, nil
}

func (s *testEventSource) Scan(_ context.Context, _ EventRequest, work *store.QueryWork, visit func(EventRow) error) error {
	return s.scan(work, visit)
}

func (s *testEventSource) Close() error {
	s.closed++
	return nil
}

const testAuthenticationURL = "/events?class_uid=3002&start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"

type unavailableEventSource struct{ *testEventSource }

func (*unavailableEventSource) EventAvailability() error { return ErrEventIndexUnavailable }

func TestEventIndexUnavailableResponse(t *testing.T) {
	for _, tc := range []struct {
		name          string
		checkEarly    bool
		wantOpenCalls int
	}{
		{name: "before reservations", checkEarly: true},
		{name: "from OpenEvents", wantOpenCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &testEventSource{
				legacyPageSource: &legacyPageSource{store: &store.Store{}},
				openErr:          fmt.Errorf("private cause: %w", ErrEventIndexUnavailable),
			}
			var source PageSource = events
			limits := DefaultQueryResourceLimits()
			if tc.checkEarly {
				source = &unavailableEventSource{events}
				limits.ScanBytes, limits.Captures = 0, 0
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 1024, 1, 1024, limits)
			defer func() {
				if err := a.Close(t.Context()); err != nil {
					t.Error(err)
				}
			}()
			bad := httptest.NewRecorder()
			a.ServeHTTP(bad, httptest.NewRequest(http.MethodGet, testAuthenticationURL+"&limit=0", nil))
			if bad.Code != http.StatusBadRequest || events.opened != 0 {
				t.Fatalf("invalid request = %d %q, opened %d captures", bad.Code, bad.Body, events.opened)
			}
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
			if out.Code != http.StatusServiceUnavailable || out.Body.String() != "event index unavailable\n" ||
				out.Header().Get("Bog-Next-Cursor") != "" || !strings.HasPrefix(out.Header().Get("Content-Type"), "text/plain") {
				t.Fatalf("events = %d %v %q", out.Code, out.Header(), out.Body)
			}
			if events.opened != tc.wantOpenCalls || events.closed != 0 {
				t.Fatalf("OpenEvents called %d times and Close called %d times", events.opened, events.closed)
			}
		})
	}
}

func TestEventResponseIsPreparedBeforeHeaders(t *testing.T) {
	line := `Jan 2 00:00:00 host sshd[42]: Accepted password for a&" from 192.0.2.10 port 4242 ssh2`
	e, ok := ingest.ProjectEvent(line)
	if !ok {
		t.Fatal("test row did not map")
	}
	row := EventRow{Raw: store.Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), Line: line}, Event: e}
	for _, tt := range []struct {
		name string
		fail bool
	}{
		{"exact escaping", false}, {"budget after preparing a row", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &testEventSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}}
			source.scan = func(work *store.QueryWork, visit func(EventRow) error) error {
				if err := visit(row); err != nil {
					return err
				}
				if tt.fail {
					return work.Charge(1024)
				}
				return nil
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 1024, 1, 1024, DefaultQueryResourceLimits())
			defer func() {
				if err := a.Close(t.Context()); err != nil {
					t.Error(err)
				}
			}()
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
			if source.opened != 1 || source.closed != 1 {
				t.Fatalf("capture opened %d times and closed %d times", source.opened, source.closed)
			}
			if out.Header().Get("Bog-Next-Cursor") != "" {
				t.Fatal("unexpected event cursor")
			}
			if tt.fail {
				if out.Code != http.StatusServiceUnavailable || out.Body.String() != "query work budget exhausted\n" ||
					!strings.HasPrefix(out.Header().Get("Content-Type"), "text/plain") {
					t.Fatalf("response = %d %v %q", out.Code, out.Header(), out.Body)
				}
				return
			}
			var got struct {
				Line  string
				Event struct {
					Class  int `json:"class_uid"`
					Status int `json:"status_id"`
					User   struct{ Name string }
				}
			}
			err := json.Unmarshal(out.Body.Bytes(), &got)
			if out.Code != http.StatusOK || err != nil || got.Line != line || got.Event.Class != 3002 ||
				got.Event.Status != 1 || got.Event.User.Name != e.User {
				t.Fatalf("response = %d %q (%v)", out.Code, out.Body, err)
			}
		})
	}
}

func TestEventResponseStringEncodingAndLimits(t *testing.T) {
	stamp := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct{ name, value string }{
		{"plain ASCII", "user-012Aa!?"},
		{"empty", ""},
		{"escaped ASCII", "\b\n\t\"\\<>&"},
		{"Unicode", "sé⌛\u2028\u2029"},
		{"malformed UTF-8", "user\xff"},
		{"chunk boundary", strings.Repeat("x", queryStringChunk-1) + "é<"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := EventRow{
				Raw: store.Row{TS: stamp, Line: tc.value},
				Event: ingest.OCSFEvent{Event: ingest.Event{
					ClassUID: ingest.Authentication, User: tc.value, Status: ingest.Success,
				}},
			}
			var encoder queryResponse
			payload, err := encoder.escapeChunk(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf("{\"ts\":\"2026-01-02T00:00:00Z\",\"line\":\"%s\",\"event\":{\"class_uid\":3002,\"user\":{\"name\":\"%s\"},\"status_id\":1}}\n", payload, payload)
			budget := queryByteBudget{limit: uint64(len(want)), err: ErrQueryResponseCapacityExhausted}
			b := queryResponse{maxBytes: len(want), reserved: queryReservation{budget: &budget}}
			defer b.release()
			work := store.NewQueryWork(t.Context(), 2*uint64(len(tc.value))+queryDeliveryWork(len(want)))
			if err := b.appendEvent(row, work); err != nil {
				t.Fatal(err)
			}
			if len(b.rows) != 1 || string(b.rows[0]) != want || b.size != len(want) || budget.used != uint64(len(want)) {
				t.Fatalf("encoded record count=%d size=%d, want one exact record of %d bytes", len(b.rows), b.size, len(want))
			}
			if err := work.Charge(1); !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("encoding left work uncharged: %v", err)
			}
			if err := b.appendEvent(row, nil); !errors.Is(err, errEventResponseFull) {
				t.Fatalf("append beyond response cap = %v", err)
			}
			b.release()
			b.size, b.maxBytes = 0, len(want)-1
			var oversized *oversizedQueryRecord
			if err := b.appendEvent(row, nil); !errors.As(err, &oversized) || oversized.required != len(want) {
				t.Fatalf("oversized first record = %v", err)
			}
		})
	}
}

func TestBulkEventResponseCoalescesCompleteRecords(t *testing.T) {
	row := EventRow{
		Raw: store.Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)},
		Event: ingest.OCSFEvent{Event: ingest.Event{
			ClassUID: ingest.Authentication, User: "a&雪", Status: ingest.Success,
		}},
	}
	lines := []string{
		strings.Repeat("a", eventResponseChunkBytes/2),
		"small\t<row>",
		strings.Repeat("b", eventResponseChunkBytes/2),
		strings.Repeat("c", eventResponseChunkBytes+1),
		"last\nrow",
		"last\nrow",
	}
	const maxBytes = 4 * eventResponseChunkBytes
	direct := queryResponse{maxBytes: maxBytes}
	for _, line := range lines {
		row.Raw.Line = line
		if err := direct.appendEvent(row, nil); err != nil {
			t.Fatal(err)
		}
	}
	budget := queryByteBudget{limit: uint64(direct.size), err: ErrQueryResponseCapacityExhausted}
	bulk := queryResponse{
		maxBytes:   direct.size,
		reserved:   queryReservation{budget: &budget},
		eventChunk: make([]byte, 0, eventResponseChunkBytes),
	}
	defer bulk.release()
	for _, line := range lines {
		row.Raw.Line = line
		if err := bulk.appendEvent(row, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := bulk.appendEvent(row, nil); !errors.Is(err, errEventResponseFull) {
		t.Fatalf("append at exact response cap = %v", err)
	}
	bulk.flushEventChunk()
	if want := 4; len(bulk.rows) != want {
		t.Fatalf("got %d delivery buffers, want %d", len(bulk.rows), want)
	}
	for _, buf := range bulk.rows {
		if cap(buf) != len(buf) || buf[len(buf)-1] != '\n' {
			t.Fatal("delivery buffer must hold complete records in exact-size backing")
		}
	}
	want, got := httptest.NewRecorder(), httptest.NewRecorder()
	if !direct.write(want, "") || !bulk.write(got, "") ||
		got.Header().Get("Content-Length") != want.Header().Get("Content-Length") ||
		got.Body.String() != want.Body.String() || budget.used != uint64(want.Body.Len()) {
		t.Fatalf("coalesced response size %d, reserved %d, want %d exact bytes", got.Body.Len(), budget.used, want.Body.Len())
	}
}

func BenchmarkBulkEventResponseEncoding(b *testing.B) {
	rows := make([]EventRow, 500)
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for i := range rows {
		user := "u" + strconv.Itoa(i)
		rows[i] = EventRow{
			Raw: store.Row{TS: ts.Add(time.Duration(i) * time.Millisecond),
				Line: "Jan 2 00:00:00 edge sshd[42]: Accepted password for " + user + " from 192.0.2.7 port 4242 ssh2"},
			Event: ingest.OCSFEvent{Event: ingest.Event{ClassUID: ingest.Authentication, User: user,
				SourceIP: "192.0.2.7", Status: ingest.Success}},
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		work := store.NewQueryWork(b.Context(), DefaultQueryWorkBudget)
		budget := queryByteBudget{limit: 1 << 20}
		response := queryResponse{maxBytes: 1 << 20, reserved: queryReservation{budget: &budget},
			eventChunk: make([]byte, 0, eventResponseChunkBytes)}
		for _, row := range rows {
			if err := response.appendEvent(row, work); err != nil {
				b.Fatal(err)
			}
		}
		response.flushEventChunk()
		response.release()
	}
}

func TestEventResponseHoldsCaptureThroughFlush(t *testing.T) {
	for _, flushErr := range []error{nil, io.ErrClosedPipe} {
		t.Run(fmt.Sprint(flushErr), func(t *testing.T) {
			source := &testEventSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}}
			source.scan = func(_ *store.QueryWork, visit func(EventRow) error) error {
				return visit(EventRow{
					Raw: store.Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), Line: "raw event"},
					Event: ingest.OCSFEvent{Event: ingest.Event{
						ClassUID: ingest.Authentication, User: "user", Status: ingest.Success,
					}},
				})
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 4096, 1, 4096, DefaultQueryResourceLimits())
			closeRetirementTestAPI(t, a)
			flushed := false
			writer := &flushEventWriter{
				ResponseRecorder: httptest.NewRecorder(),
				flush: func() error {
					flushed = true
					if source.closed != 0 || len(a.captures.live) != 1 || a.initResources().response.used == 0 {
						t.Error("capture or response bytes released before flush")
					}
					return flushErr
				},
			}
			a.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
			if !flushed || writer.Code != http.StatusOK || source.closed != 1 ||
				len(a.captures.live) != 0 || a.initResources().response.used != 0 {
				t.Fatalf("after response: flushed=%t status=%d close calls=%d", flushed, writer.Code, source.closed)
			}
		})
	}
}

type flushEventWriter struct {
	*httptest.ResponseRecorder
	flush func() error
}

func (w *flushEventWriter) FlushError() error { return w.flush() }

func TestEventResponseReleasesCaptureAfterInterruptedDelivery(t *testing.T) {
	for _, writeErr := range []error{io.ErrClosedPipe, nil} {
		name := "short write"
		if writeErr != nil {
			name = "write error"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			source := &testEventSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}}
			source.scan = func(_ *store.QueryWork, visit func(EventRow) error) error {
				return visit(EventRow{
					Raw: store.Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), Line: "event"},
					Event: ingest.OCSFEvent{Event: ingest.Event{
						ClassUID: ingest.Authentication, User: "user", Status: ingest.Success,
					}},
				})
			}
			a := NewWithPageSourceAndQueryResources(source, nil, 1024, 1, 4096, DefaultQueryResourceLimits())
			closeRetirementTestAPI(t, a)
			writer := &interruptedEventWriter{
				ResponseRecorder: httptest.NewRecorder(),
				write: func() {
					if source.opened != 1 || source.closed != 0 {
						t.Errorf("delivery owns %d opened and %d closed captures", source.opened, source.closed)
					}
					cancel()
				},
				err: writeErr,
			}
			a.ServeHTTP(writer, httptest.NewRequestWithContext(ctx, http.MethodGet, testAuthenticationURL, nil))
			res := a.initResources()
			if writer.Code != http.StatusOK || ctx.Err() == nil || source.closed != 1 ||
				len(a.captures.live) != 0 || res.scan.used != 0 || res.response.used != 0 {
				t.Fatalf("after interrupted write code=%d cancelled=%t closed=%d live=%d scan=%d response=%d",
					writer.Code, ctx.Err() != nil, source.closed, len(a.captures.live), res.scan.used, res.response.used)
			}
		})
	}
}

type interruptedEventWriter struct {
	*httptest.ResponseRecorder
	write func()
	err   error
}

func (w *interruptedEventWriter) Write([]byte) (int, error) {
	w.write()
	return 0, w.err
}

func TestEventsShareRawQueryAdmission(t *testing.T) {
	started := make(chan struct{})
	resume := make(chan struct{})
	source := &testEventSource{
		legacyPageSource: &legacyPageSource{store: &store.Store{}},
		scan: func(*store.QueryWork, func(EventRow) error) error {
			close(started)
			<-resume
			return nil
		},
	}
	a := NewWithPageSourceAndQueryResources(source, nil, 1024, 1, 1024, DefaultQueryResourceLimits())
	out, done := httptest.NewRecorder(), make(chan struct{})
	go func() {
		defer close(done)
		a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
	}()
	t.Cleanup(func() {
		close(resume)
		select {
		case <-done:
			if out.Code != http.StatusOK {
				t.Errorf("events = %d %q", out.Code, out.Body)
			}
		case <-time.After(5 * time.Second):
			t.Error("event query did not finish")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := a.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("event query did not start")
	}
	raw := httptest.NewRecorder()
	a.ServeHTTP(raw, httptest.NewRequest(http.MethodGet, queryBounds, nil))
	if raw.Code != http.StatusServiceUnavailable || raw.Body.String() != "query capacity exhausted\n" {
		t.Fatalf("raw query = %d %q", raw.Code, raw.Body)
	}
}
