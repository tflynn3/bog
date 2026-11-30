package httpapi

import (
	"bog/internal/store"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
