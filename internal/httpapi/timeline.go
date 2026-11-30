package httpapi

import (
	"bog/internal/store"
	"bytes"
	"errors"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"
)

var timelineTemplate = template.Must(template.New("timeline.html").Funcs(template.FuncMap{"pivot": timelinePivot}).ParseFS(browserAssets, "browser/timeline.html"))
var timelineWatchEnabled = func() bool { _, err := browserAssets.ReadFile("browser/timeline-watch.js"); return err == nil }()

type timelineView struct {
	Start, End, Key, Value   string
	Rows                     []timelineRow
	Omitted, Searched, Watch bool
}

func timelinePivot(start, end, key, value string) string {
	q := url.Values{"start": {start}, "end": {end}, "key": {key}, "value": {value}}
	return "/timeline?" + q.Encode()
}

func (a *API) timeline(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, "invalid query", 400)
		return
	}
	if err = checkQueryFields(q, "start", "end", "key", "value"); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	v := timelineView{Start: q.Get("start"), End: q.Get("end"), Key: q.Get("key"), Value: q.Get("value"), Watch: timelineWatchEnabled}
	if len(q) > 0 {
		if (v.Key != "user" && v.Key != "host" && v.Key != "request") || v.Value == "" || !utf8.ValidString(v.Value) {
			http.Error(w, "invalid filter", 400)
			return
		}
		start, e := store.ParseTime(v.Start)
		if e != nil {
			http.Error(w, "invalid start", 400)
			return
		}
		end := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
		if v.End != "" {
			end, e = store.ParseTime(v.End)
			if e != nil {
				http.Error(w, "invalid end", 400)
				return
			}
		}
		if end.Before(start) {
			http.Error(w, "invalid range", 400)
			return
		}
		if !a.captures.startQuery() {
			writeQueryError(w, ErrQueryCapacityExhausted)
			return
		}
		defer a.captures.finishQuery()
		resources := a.initResources()
		slot, e := a.captures.reserve(resources.captures)
		if e != nil {
			writeQueryError(w, e)
			return
		}
		defer a.captures.done(slot, true)
		memory := queryReservation{budget: &resources.response}
		defer memory.release()
		work := store.NewQueryWork(r.Context(), a.queryWorkBudget)
		v.Rows, v.Omitted, e = a.readTimeline(r.Context(), PageFilter{Start: start, End: end}, v.Key, v.Value, work, slot, &memory)
		if e != nil {
			writeQueryError(w, e)
			return
		}
		v.Searched = true
		a.renderTimeline(w, v, &memory, work)
		return
	}
	memory := queryReservation{budget: &a.initResources().response}
	defer memory.release()
	a.renderTimeline(w, v, &memory, store.NewQueryWork(r.Context(), a.queryWorkBudget))
}
func (a *API) renderTimeline(w http.ResponseWriter, v timelineView, memory *queryReservation, work *store.QueryWork) {
	// Cap the template output before committing headers.
	body := timelineBuffer{limit: a.maxResponseBytes, memory: memory}
	if err := timelineTemplate.Execute(&body, v); err != nil {
		if errors.Is(err, ErrQueryResponseCapacityExhausted) {
			writeQueryError(w, err)
			return
		}
		log.Printf("render timeline: %v", err)
		http.Error(w, "timeline unavailable", 500)
		return
	}
	if err := work.Charge(uint64(body.Len()/16 + 1)); err != nil {
		writeQueryError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if _, err := w.Write(body.Bytes()); err != nil {
		log.Printf("serve timeline: %v", err)
	}
}

// timelineBuffer admits output before allocating and refuses oversized HTML.
type timelineBuffer struct {
	bytes.Buffer
	limit  int
	memory *queryReservation
}

func (b *timelineBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-b.Len() {
		return 0, ErrQueryResponseCapacityExhausted
	}
	if err := b.memory.grow(uint64(len(p)) * 2); err != nil {
		return 0, err
	}
	return b.Buffer.Write(p)
}
