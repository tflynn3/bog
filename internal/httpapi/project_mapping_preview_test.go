package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

type previewTestSource struct{ released int }

func (*previewTestSource) PageScanBytes(PageRequest) uint64 { return 1024 }
func (s *previewTestSource) Page(_ context.Context, req PageRequest, _ *store.QueryWork) (PageResult, error) {
	lines := []string{"plain", "login user=ana", "other"}
	i := 0
	if req.After != "" {
		i = int(req.After[0] - '0')
	}
	if i >= len(lines) {
		return PageResult{Capture: "view"}, nil
	}
	ts, _ := time.Parse(time.RFC3339, "2026-01-01T00:00:01Z")
	return PageResult{Capture: "view", Rows: []PageRow{{Row: store.Row{TS: ts, Line: lines[i]}, Position: PagePosition(string(rune('1' + i)))}}, More: i+1 < len(lines)}, nil
}
func (s *previewTestSource) Release(string) error { s.released++; return nil }

func TestProjectMappingPreview(t *testing.T) {
	source := &previewTestSource{}
	resources := NewProjectQueryResources(QueryResourceLimits{ResponseBytes: 1 << 20, ScanBytes: 16 << 20, Captures: 4}, 2, func() {})
	api := NewWithPageSourceAndQueryResources(source, nil, 1<<20, 2, DefaultQueryWorkBudget, QueryResourceLimits{}, resources)
	closeRetirementTestAPI(t, api)
	h := newMappingTestHandler(t, nil, api.routes)
	path := "/projects/a/ocsf-mappings/preview?start=2026-01-01T00:00:00Z&end=2026-01-01T00:00:04Z&limit=3"
	w := mappingTestRequest(t, h, "reader", http.MethodPost, path, strings.NewReader(mappingTestDocument))
	var got struct {
		Examined, Mapped, Unmapped int
		Rows                       []struct {
			Line  string
			Event *struct {
				ClassUID int `json:"class_uid"`
			}
		}
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil {
		t.Fatalf("preview: %d %s", w.Code, w.Body)
	}
	if got.Examined != 3 || got.Mapped != 1 || got.Unmapped != 2 || len(got.Rows) != 3 || got.Rows[0].Line != "plain" || got.Rows[0].Event != nil || got.Rows[1].Event == nil || got.Rows[1].Event.ClassUID != 3002 || got.Rows[2].Line != "other" || source.released != 1 {
		t.Fatalf("preview = %+v, released %d", got, source.released)
	}
	for _, tc := range []struct {
		principal, path string
		status          int
	}{{"manager", path, 403}, {"reader", strings.Replace(path, "/a/", "/b/", 1), 403}, {"reader", path + "&limit=1", 400}} {
		w = mappingTestRequest(t, h, tc.principal, http.MethodPost, tc.path, strings.NewReader(mappingTestDocument))
		if w.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.path, w.Code, w.Body)
		}
	}
	w = mappingTestRequest(t, h, "reader", http.MethodPost, "/projects/a/query", nil)
	if w.Code != 405 {
		t.Fatalf("POST query: %d", w.Code)
	}
}
