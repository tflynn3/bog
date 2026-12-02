package httpapi

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

type reservedEventTestSource struct {
	*legacyPageSource
	t     *testing.T
	open  func(func(uint64) error) (EventCapture, error)
	scan  func(EventRequest) error
	opens int
	pins  int
}

func (s *reservedEventTestSource) OpenEvents(context.Context, EventRequest, *store.QueryWork) (EventCapture, error) {
	s.t.Fatal("legacy OpenEvents called for a reservation-capable source")
	return nil, errPageSourceContract
}

func (s *reservedEventTestSource) OpenEventsWithScanReservation(_ context.Context, req EventRequest, _ *store.QueryWork, reserve func(uint64) error) (EventCapture, error) {
	s.opens++
	if req.ScanBytes != 0 {
		s.t.Fatalf("pinned opener got %d preflight bytes", req.ScanBytes)
	}
	s.pins++
	return s.open(reserve)
}

func (s *reservedEventTestSource) Scan(_ context.Context, req EventRequest, _ *store.QueryWork, _ func(EventRow) error) error {
	return s.scan(req)
}

func (s *reservedEventTestSource) ScanProjected(_ context.Context, req EventRequest, _ *store.QueryWork, _ func(time.Time, ingest.OCSFEvent) error) error {
	return s.scan(req)
}

func (s *reservedEventTestSource) Close() error {
	s.pins--
	if s.pins != 0 {
		s.t.Errorf("source pins after close = %d, want zero", s.pins)
	}
	return nil
}

func TestEventsReservePinnedScanCapacity(t *testing.T) {
	const limit = 8
	invalidSource := errors.New("source failed after reservation")
	for _, tc := range []struct {
		name, message    string
		bound            uint64
		openErr, scanErr error
		holdCapture      bool
		code, wantScans  int
	}{
		{name: "zero bytes", code: 200, wantScans: 1},
		{name: "inclusive limit", bound: limit, code: 200, wantScans: 1},
		{name: "scan capacity", bound: limit + 1, code: 503, message: "query scan capacity exhausted"},
		{name: "unbounded scan", bound: math.MaxUint64, code: 503, message: "query scan capacity exhausted"},
		{name: "capture capacity", bound: limit, holdCapture: true, code: 503, message: "query capture capacity exhausted"},
		{name: "open failure", bound: limit, openErr: invalidSource, code: 500, message: "query failed"},
		{name: "work failure", bound: limit, scanErr: store.ErrQueryWorkExhausted, code: 503, message: "query work budget exhausted", wantScans: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &reservedEventTestSource{t: t}
			limits := QueryResourceLimits{ScanBytes: limit, ResponseBytes: 1024, Captures: 1}
			a := NewWithPageSourceAndQueryResources(s, nil, 1024, 1, 1024, limits)
			closeRetirementTestAPI(t, a)
			res := a.initResources()
			if tc.holdCapture {
				slot, err := a.captures.reserve(limits.Captures)
				if err != nil {
					t.Fatal(err)
				}
				defer a.captures.done(slot, true)
			}
			s.open = func(reserve func(uint64) error) (EventCapture, error) {
				if len(a.captures.live) != 1 || res.scan.used != 0 {
					t.Fatalf("before reservation: capture slots = %d, scan bytes = %d", len(a.captures.live), res.scan.used)
				}
				if err := reserve(tc.bound); err != nil {
					return nil, errors.Join(err, s.Close())
				}
				if tc.openErr != nil {
					return nil, errors.Join(tc.openErr, s.Close())
				}
				return s, nil
			}
			scans := 0
			s.scan = func(req EventRequest) error {
				scans++
				if req.ScanBytes != tc.bound || res.scan.used != tc.bound || s.pins != 1 {
					t.Fatalf("scan: request = %d bytes, pool = %d bytes, pins = %d", req.ScanBytes, res.scan.used, s.pins)
				}
				return tc.scanErr
			}
			out := httptest.NewRecorder()
			a.ServeHTTP(out, httptest.NewRequest(http.MethodGet, testAuthenticationURL, nil))
			if tc.code != 200 {
				assertQueryRejection(t, out, tc.code, tc.message)
			} else if out.Code != 200 || out.Body.Len() != 0 {
				t.Fatalf("events = %d %q", out.Code, out.Body)
			}
			wantSlots, wantOpens := 0, 1
			if tc.holdCapture {
				wantSlots, wantOpens = 1, 0
			}
			if s.opens != wantOpens || scans != tc.wantScans || s.pins != 0 || len(a.captures.live) != wantSlots ||
				res.scan.used != 0 || res.response.used != 0 {
				t.Fatalf("opens = %d, scans = %d, pins = %d, slots = %d, scan bytes = %d, response bytes = %d",
					s.opens, scans, s.pins, len(a.captures.live), res.scan.used, res.response.used)
			}
		})
	}
}

func TestSharedTimelineUsesPinnedEventReservation(t *testing.T) {
	const limit = 8
	s := &reservedEventTestSource{t: t}
	limits := QueryResourceLimits{ScanBytes: limit, ResponseBytes: 1 << 20, Captures: 1}
	h := newSharedTimelineTestHandler(t, limits, 1<<20, 1<<20, s, &countTestSource{}, &countTestSource{})
	res := h.timeline.resources.queries
	scans := 0
	s.scan = func(req EventRequest) error {
		scans++
		if req.Limit != 0 || req.ScanBytes != limit || res.scan.used != limit || s.pins != 1 {
			t.Fatalf("shared scan: request = %+v, scan bytes = %d, pins = %d", req, res.scan.used, s.pins)
		}
		return nil
	}
	for _, bound := range []uint64{limit + 1, limit} {
		s.open = func(reserve func(uint64) error) (EventCapture, error) {
			if len(res.sharedCaptures) != 1 || res.scan.used != 0 {
				t.Fatalf("before shared reservation: capture slots = %d, scan bytes = %d", len(res.sharedCaptures), res.scan.used)
			}
			if err := reserve(bound); err != nil {
				return nil, errors.Join(err, s.Close())
			}
			return s, nil
		}
		out := sharedTimelineTestGet(t, h, projectTimelineCountsPath+countsQuery, "reader")
		if bound > limit {
			assertQueryRejection(t, out, http.StatusServiceUnavailable, "query scan capacity exhausted")
			if scans != 0 {
				t.Fatalf("capacity refusal ran %d scans", scans)
			}
		} else if out.Code != 200 || !strings.Contains(out.Body.String(), `id="event-counts-table"`) || scans != 1 {
			t.Fatalf("shared counts = %d %q, scans = %d", out.Code, out.Body, scans)
		}
		if s.pins != 0 {
			t.Fatalf("pins after shared error or delivery = %d", s.pins)
		}
		assertSharedTimelineDrained(t, h)
	}
}
