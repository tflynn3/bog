package httpapi

import (
	"embed"
	"log"
	"net/http"
	"strings"
)

//go:embed browser/*
var browserAssets embed.FS

func browser(w http.ResponseWriter, r *http.Request) {
	name := ""
	switch r.URL.Path {
	case "/":
		name = "index.html"
	case "/ui/search.js":
		name = "search.js"
	case "/ui/events.js":
		name = "events.js"
	case "/ui/style.css":
		name = "style.css"
	case "/ui/live.js":
		name = "live.js"
	case "/ui/status.js":
		name = "status.js"
	default:
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	data, err := browserAssets.ReadFile("browser/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	switch name {
	case "index.html":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if _, err := browserAssets.ReadFile("browser/live.js"); err == nil {
			data = []byte(strings.Replace(string(data), "<!-- optional live module -->", `<script defer src="/ui/live.js"></script>`, 1))
		}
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
