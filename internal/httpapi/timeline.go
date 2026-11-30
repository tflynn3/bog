package httpapi

import (
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"

	"bog/internal/store"
)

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
