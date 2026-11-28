package httpapi

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBrowserRoutes(t *testing.T) {
	tests := []struct {
		method, path          string
		status                int
		contentType, contains string
	}{
		{"GET", "/", 200, "text/html", "Start (UTC)"},
		{"GET", "/ui/search.js", 200, "text/javascript", "Bog-Next-Cursor"},
		{"GET", "/ui/style.css", 200, "text/css", "white-space"},
		{"GET", "/missing", 404, "", ""},
		{"GET", "/ui/index.html", 404, "", ""},
		{"POST", "/", 405, "", ""},
		{"POST", "/missing", 404, "", ""},
		{"HEAD", "/", 200, "text/html", ""},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			browser(w, httptest.NewRequest(tc.method, tc.path, nil))
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d", w.Code, tc.status)
			}
			if tc.contentType != "" && !strings.HasPrefix(w.Header().Get("Content-Type"), tc.contentType) {
				t.Errorf("content type = %q", w.Header().Get("Content-Type"))
			}
			if !strings.Contains(w.Body.String(), tc.contains) {
				t.Errorf("body missing %q", tc.contains)
			}
			if tc.method == "HEAD" && w.Body.Len() != 0 {
				t.Error("HEAD returned a body")
			}
		})
	}
}

func TestBrowserOptionalLiveAsset(t *testing.T) {
	w := httptest.NewRecorder()
	browser(w, httptest.NewRequest("GET", "/", nil))
	_, err := browserAssets.ReadFile("browser/live.js")
	if got := strings.Contains(w.Body.String(), `<script defer src="/ui/live.js"></script>`); got != (err == nil) {
		t.Fatalf("live script present = %v, asset error = %v", got, err)
	}
}
