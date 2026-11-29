package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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
			} else if err != nil || req.Filter != tt.want || req.Limit != tt.limit || !req.Start.Equal(req.End) {
				t.Fatalf("parseEvents = %+v, %v, want %+v and limit %d", req, err, tt.want, tt.limit)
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
	e, ok := ingest.MapEvent(line)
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
