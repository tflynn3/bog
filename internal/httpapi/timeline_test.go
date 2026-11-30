package httpapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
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
	if strings.Count(body, "data-row-id=") != 100 || !strings.Contains(body, "Older matches omitted") || !strings.Contains(body, "neighbor") || !strings.Contains(body, "&lt;match&gt;") {
		t.Fatalf("unexpected timeline: %s", body)
	}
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
