package httpapi

import (
	"bytes"
	"context"
	"embed"
	"html/template"
	"log"
	"net/http"
	"net/url"
)

//go:embed browser/*
var browserAssets embed.FS

var browserPage = template.Must(template.New("index.html").Funcs(patternTemplateFuncs).ParseFS(browserAssets, "browser/index.html"))

var browserLiveEnabled = func() bool {
	_, err := browserAssets.ReadFile("browser/live.js")
	return err == nil
}()

type browserHandler struct {
	status   BrowserStatusProvider
	patterns bool
}

// NewBrowserHandler serves the browser UI and its database status JSON.
func NewBrowserHandler(status BrowserStatusProvider) http.Handler {
	return browserHandler{status: status}
}

// BrowserHandler serves the homepage for this API's available routes.
func (a *API) BrowserHandler(status BrowserStatusProvider) http.Handler {
	return browserHandler{status: status, patterns: a.hasPatternsPage()}
}

type browserPatternsKey struct{}

func browserProjectPrefix(ctx context.Context) string {
	project := projectCursorScopeFor(ctx).project
	if project == "" {
		return ""
	}
	return "/projects/" + url.PathEscape(project)
}

func (h browserHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := ""
	path := r.URL.Path
	if prefix := browserProjectPrefix(r.Context()); prefix != "" && path == prefix+"/" {
		path = "/"
	}
	switch path {
	case "/":
		w.Header().Set("Cache-Control", "no-store")
	case "/statusz":
		if h.status == nil {
			http.NotFound(w, r)
			return
		}
		h.serveStatusJSON(w, r)
		return
	case "/ui/search.js":
		name = "search.js"
	case "/ui/events.js":
		name = "events.js"
	case "/ui/style.css":
		name = "style.css"
	case "/ui/live.js":
		name = "live.js"
	case "/ui/timeline-watch.js":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		name = "timeline-watch.js"
	default:
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if path == "/" {
		h.servePage(w, r)
		return
	}
	data, err := browserAssets.ReadFile("browser/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	switch name {
	case "style.css":
		w.Header().Set("Content-Type", "text/css; charset=utf-8")
	default:
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method == http.MethodHead {
		return
	}
	if _, err := w.Write(data); err != nil {
		log.Printf("serve browser asset %s: %v", name, err)
	}
}

func (h browserHandler) servePage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		return
	}
	var status *BrowserStatus
	prefix := browserProjectPrefix(r.Context())
	projectPatterns, _ := r.Context().Value(browserPatternsKey{}).(bool)
	if h.status != nil && prefix == "" {
		snapshot, err := h.status(r.Context())
		if err != nil {
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		status = &snapshot
	}
	page := struct {
		Live     bool
		Patterns bool
		Status   browserStatusView
		Prefix   string
	}{browserLiveEnabled, h.patterns || projectPatterns, renderBrowserStatus(status), prefix}
	var body bytes.Buffer
	if err := browserPage.Execute(&body, page); err != nil {
		log.Printf("render browser page: %v", err)
		http.Error(w, "browser page unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if _, err := w.Write(body.Bytes()); err != nil {
		log.Printf("serve browser page: %v", err)
	}
}
