package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const requestSearchURL = "/query/requests?start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z"
const validRequestSearchURL = requestSearchURL + "&service=api&request_id=r-7"

func TestParseRequestSearch(t *testing.T) {
	for _, tt := range []struct {
		name, target string
		filter       ingest.RequestFilter
		limit        int
	}{
		{"default", validRequestSearchURL, ingest.RequestFilter{Service: "api", RequestID: "r-7"}, 500},
		{"lower limit", validRequestSearchURL + "&limit=1", ingest.RequestFilter{Service: "api", RequestID: "r-7"}, 1},
		{"upper limit and decoding", requestSearchURL + "&service=api+edge&request_id=%252D%2B&limit=1000",
			ingest.RequestFilter{Service: "api edge", RequestID: "%2D+"}, 1000},
		{"zero limit", validRequestSearchURL + "&limit=0", ingest.RequestFilter{}, 0},
		{"too many rows", validRequestSearchURL + "&limit=1001", ingest.RequestFilter{}, 0},
		{"repeated limit", validRequestSearchURL + "&limit=1&limit=2", ingest.RequestFilter{}, 0},
		{"empty limit", validRequestSearchURL + "&limit=", ingest.RequestFilter{}, 0},
		{"missing service", requestSearchURL + "&request_id=r-7", ingest.RequestFilter{}, 0},
		{"empty id", requestSearchURL + "&service=api&request_id=", ingest.RequestFilter{}, 0},
		{"repeated id", validRequestSearchURL + "&request_id=r-7", ingest.RequestFilter{}, 0},
		{"repeated service", validRequestSearchURL + "&service=api", ingest.RequestFilter{}, 0},
		{"invalid escape", validRequestSearchURL + "&limit=%XY", ingest.RequestFilter{}, 0},
		{"unknown parameter", validRequestSearchURL + "&cursor=x", ingest.RequestFilter{}, 0},
		{"repeated start", validRequestSearchURL + "&start=2026-01-01T00:00:00Z", ingest.RequestFilter{}, 0},
		{"missing start", "/query/requests?end=2026-01-01T00:00:00Z&service=api&request_id=x", ingest.RequestFilter{}, 0},
		{"invalid end", "/query/requests?start=2026-01-01T00:00:00Z&end=2026-01-02&service=api&request_id=x", ingest.RequestFilter{}, 0},
		{"reversed bounds", "/query/requests?start=2026-01-02T00:00:00Z&end=2026-01-01T00:00:00Z&service=api&request_id=x", ingest.RequestFilter{}, 0},
		{"equal bounds", "/query/requests?start=2026-01-02T00:00:00Z&end=2026-01-02T01:00:00%2B01:00&service=api&request_id=x",
			ingest.RequestFilter{Service: "api", RequestID: "x"}, 500},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseRequestSearch(httptest.NewRequest(http.MethodGet, tt.target, nil))
			if tt.limit == 0 {
				if err == nil {
					t.Fatalf("invalid request passed with %+v", got)
				}
			} else if err != nil || got.Limit != tt.limit || got.Filter != tt.filter {
				t.Fatalf("parse = %+v, %v; want filter %+v, limit %d", got, err, tt.filter, tt.limit)
			}
		})
	}
}

type requestTimingSource struct {
	requestTestSource
}

func (s *requestTimingSource) OpenRequestSearch(context.Context) (RequestSearchCapture, error) {
	time.Sleep(2 * time.Millisecond)
	return s, nil
}

func (*requestTimingSource) Scan(ctx context.Context, _ RequestSearch, _ int, _ *store.QueryWork, _ func(store.Row) error) error {
	phases := RequestSearchPhasesFromContext(ctx)
	phases.WALRead = time.Millisecond
	phases.WALDecode = time.Millisecond
	phases.RetainedDecode = 4 * time.Millisecond
	time.Sleep(6 * time.Millisecond)
	return nil
}

func TestRequestSearchPhaseMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &requestTimingSource{requestTestSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}}}
		a := NewWithPageSourceAndQueryResources(s, nil, 4096, 1, DefaultQueryWorkBudget, DefaultQueryResourceLimits())
		closeRetirementTestAPI(t, a)
		for range 2 {
			w := httptest.NewRecorder()
			a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, validRequestSearchURL, nil))
			if w.Code != http.StatusOK || w.Body.Len() != 0 {
				t.Fatalf("request search returned %d %q", w.Code, w.Body)
			}
		}
		samples := scrapeTestMetrics(t, a)
		for phase, seconds := range map[string]float64{
			"capture": 0.004, "scan": 0.012, "wal_uncovered": 0, "wal_read": 0.002,
			"wal_decode": 0.002, "retained_uncovered": 0, "retained_decode": 0.008,
		} {
			requireMetric(t, samples, "bog_request_search_phase_seconds_total{phase="+strconv.Quote(phase)+"}", seconds)
		}
	})
}

type requestTestSource struct {
	*legacyPageSource
	row            store.Row
	bound          uint64
	opened, closed int
}

func (s *requestTestSource) OpenRequestSearch(context.Context) (RequestSearchCapture, error) {
	s.opened++
	return s, nil
}
func (s *requestTestSource) ScanBytes(RequestSearch, int) uint64 { return s.bound }
func (s *requestTestSource) Scan(_ context.Context, _ RequestSearch, _ int, _ *store.QueryWork, visit func(store.Row) error) error {
	if s.row.Line == "" {
		return nil
	}
	return visit(s.row)
}
func (s *requestTestSource) Close() error {
	s.closed++
	return nil
}

type requestDeliveryWriter struct {
	*httptest.ResponseRecorder
	duringWrite func()
}

func (w requestDeliveryWriter) Write(p []byte) (int, error) {
	w.duringWrite()
	return w.ResponseRecorder.Write(p)
}

func TestRequestSearchRouteAdmission(t *testing.T) {
	source := &requestTestSource{legacyPageSource: &legacyPageSource{store: &store.Store{}}, bound: 1024}
	a := NewWithPageSourceAndQueryResources(source, nil, 1024, 1, 4096, QueryResourceLimits{ResponseBytes: 1024, ScanBytes: 1024, Captures: 1})
	t.Cleanup(func() {
		if err := a.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	send := func(method, target string, status int) *httptest.ResponseRecorder {
		t.Helper()
		out := httptest.NewRecorder()
		a.ServeHTTP(out, httptest.NewRequest(method, target, nil))
		if out.Code != status {
			t.Fatalf("%s %s: status = %d, want %d, body %q", method, target, out.Code, status, out.Body)
		}
		return out
	}
	if got := send(http.MethodPost, "/query/requests", http.StatusMethodNotAllowed).Header().Get("Allow"); got != "GET" {
		t.Fatalf("Allow = %s", got)
	}
	send(http.MethodPost, "/query", http.StatusMethodNotAllowed)
	send(http.MethodGet, requestSearchURL, http.StatusBadRequest)
	if source.opened != 0 {
		t.Fatal("invalid request pinned storage")
	}
	out := send(http.MethodGet, validRequestSearchURL, http.StatusOK)
	if out.Body.Len() != 0 || out.Header().Get("Content-Length") != "0" || out.Header().Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("confirmed miss = %v %q", out.Header(), out.Body)
	}
	source.bound++
	send(http.MethodGet, validRequestSearchURL, http.StatusServiceUnavailable)
	if source.closed != 2 {
		t.Fatal("failed scan reservation leaked capture")
	}
	source.bound--
	source.row = store.Row{TS: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Line: "service=api request_id=r-7 café"}
	writer := requestDeliveryWriter{ResponseRecorder: httptest.NewRecorder(), duringWrite: func() {
		if source.opened != 3 || source.closed != 2 {
			t.Fatal("capture released before delivery")
		}
		scan := queryReservation{budget: &a.initResources().scan}
		if err := scan.grow(1); err != ErrQueryScanCapacityExhausted {
			scan.release()
			t.Fatalf("scan reservation released before delivery: %v", err)
		}
		send(http.MethodGet, "/query?start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z", http.StatusServiceUnavailable)
	}}
	a.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, validRequestSearchURL, nil))
	if writer.Code != http.StatusOK || source.closed != 3 || writer.Header().Get("Content-Length") != strconv.Itoa(writer.Body.Len()) {
		t.Fatalf("hit = %d %v %q, closed=%d", writer.Code, writer.Header(), writer.Body, source.closed)
	}
	if got, err := store.Decode(writer.Body.Bytes()); err != nil || len(got) != 1 || got[0] != source.row {
		t.Fatalf("raw response = %v, %v", got, err)
	}
}
