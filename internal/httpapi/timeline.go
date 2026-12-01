package httpapi

import (
	"errors"
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"

	"bog/internal/store"
)

func parseTimelineQuery(r *http.Request) (timelineView, PageFilter, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return timelineView{}, PageFilter{}, errors.New("invalid query")
	}
	v, filter, err := parseTimelineFilter(values)
	v.Prefix = browserProjectPrefix(r.Context())
	v.CanReport = v.Prefix == "" || projectExportAccessFor(r.Context()).policy != nil
	return v, filter, err
}

func parseTimelineFilter(values url.Values) (timelineView, PageFilter, error) {
	if err := checkQueryFields(values, "start", "end", "key", "value"); err != nil {
		return timelineView{}, PageFilter{}, err
	}
	v := timelineView{
		Start: values.Get("start"), End: values.Get("end"),
		Key: values.Get("key"), Value: values.Get("value"),
		Searched: len(values) != 0, Watch: timelineWatchEnabled,
	}
	if !v.Searched {
		return v, PageFilter{}, nil
	}
	if (v.Key != "user" && v.Key != "host" && v.Key != "request") || v.Value == "" || !utf8.ValidString(v.Value) {
		return v, PageFilter{}, errors.New("invalid filter")
	}
	start, err := store.ParseTime(v.Start)
	if err != nil {
		return v, PageFilter{}, errors.New("invalid start")
	}
	end := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	if v.End != "" {
		end, err = store.ParseTime(v.End)
		if err != nil {
			return v, PageFilter{}, errors.New("invalid end")
		}
	}
	if end.Before(start) {
		return v, PageFilter{}, errors.New("invalid range")
	}
	return v, PageFilter{Start: start, End: end}, nil
}

func (a *API) timeline(w http.ResponseWriter, r *http.Request) {
	v, filter, err := parseTimelineQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if v.Searched {
		release, ok := admitScopedProjectSearch(w, r)
		if !ok {
			return
		}
		defer release()
		if !a.captures.startQuery() {
			writeQueryError(w, ErrQueryCapacityExhausted)
			return
		}
		defer a.captures.finishQuery()
	}
	work := store.NewQueryWork(r.Context(), a.queryWorkBudget)
	memory := queryReservation{budget: &a.initResources().response}
	defer memory.release()
	if !v.Searched {
		a.renderTimeline(w, v, &memory, work)
		return
	}
	err = a.withTimelinePages(r.Context(), v, filter, work, &memory, func(snapshot timelineView) error {
		a.renderTimeline(w, snapshot, &memory, work)
		return nil
	})
	if err != nil {
		writeQueryError(w, err)
	}
}
