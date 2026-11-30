package httpapi

import (
	"context"
	"errors"
	"html"
	"html/template"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"bog/internal/store"
)

var timelineTemplate = template.Must(template.New("timeline.html").
	Funcs(template.FuncMap{"pivot": timelinePivot, "raw": timelineRaw}).
	ParseFS(browserAssets, "browser/timeline.html"))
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

func timelineRaw(line string) template.HTML {
	// The HTML parser normalizes literal CRs and discards the first LF in a
	// pre element. Escape user text before preserving those characters.
	escaped := strings.ReplaceAll(html.EscapeString(line), "\r", "&#13;")
	if strings.HasPrefix(escaped, "\n") {
		escaped = "\n" + escaped
	}
	return template.HTML(escaped)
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
	// Template expressions may temporarily hold escaped text, a percent-
	// encoded pivot, and formatter copies before they reach the writer.
	largestText := timelineEscapedTextBytes(v.Value)
	var largestID uint64
	for _, row := range v.Rows {
		if err := work.Charge(queryDeliveryWork(len(row.Row.Line) + len(row.Previous) + len(row.Next))); err != nil {
			writeQueryError(w, err)
			return
		}
		largestText = max(largestText, timelineEscapedTextBytes(row.Row.Line),
			timelineEscapedTextBytes(row.Previous), timelineEscapedTextBytes(row.Next),
			timelineEscapedTextBytes(string(row.Position)), timelineEscapedTextBytes(row.Event.CommandLine))
		for _, ids := range row.IDs {
			for _, id := range ids {
				largestID = max(largestID, uint64(len(id)))
			}
		}
	}
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	pivotBytes := 32 * (largestID + uint64(len(v.Start)+len(v.End)))
	if err := scratch.grow(2048 + max(8*largestText, pivotBytes)); err != nil {
		writeQueryError(w, err)
		return
	}
	body := timelineBuffer{limit: a.maxResponseBytes, memory: memory, work: work}
	if err := timelineTemplate.Execute(&body, v); err != nil {
		if errors.Is(err, ErrQueryResponseCapacityExhausted) || errors.Is(err, store.ErrQueryWorkExhausted) ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			writeQueryError(w, err)
			return
		}
		log.Printf("render timeline: %v", err)
		http.Error(w, "timeline unavailable", 500)
		return
	}
	scratch.release()
	if err := work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		writeQueryError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(body.data)))
	n, err := w.Write(body.data)
	if err == nil && n != len(body.data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		log.Printf("serve timeline: %v", err)
	}
}

// Use the larger escaping expansion of html/template and timelineRaw.
func timelineEscapedTextBytes(s string) uint64 {
	n := uint64(len(s))
	for i := range len(s) {
		switch s[i] {
		case '&', '"', '\'', '+', '\r':
			n += 4
		case '<', '>':
			n += 3
		case 0:
			n += 2
		}
	}
	return n + 1 // A leading LF may need a second LF in a pre element.
}

// timelineBuffer admits output before allocating and refuses oversized HTML.
type timelineBuffer struct {
	data   []byte
	limit  int
	memory *queryReservation
	work   *store.QueryWork
}

func (b *timelineBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-len(b.data) {
		return 0, ErrQueryResponseCapacityExhausted
	}
	if err := b.work.Charge(queryDeliveryWork(len(p))); err != nil {
		return 0, err
	}
	size := len(b.data) + len(p)
	if oldCap := cap(b.data); size > oldCap {
		newCap := max(size, oldCap+min(oldCap, b.limit-oldCap))
		if err := b.memory.grow(uint64(newCap)); err != nil {
			return 0, err
		}
		data := make([]byte, len(b.data), newCap)
		copy(data, b.data)
		b.data = data
		b.memory.ReleaseQueryBytes(uint64(oldCap))
	}
	b.data = append(b.data, p...)
	return len(p), nil
}
