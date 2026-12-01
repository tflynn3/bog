package httpapi

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"unicode/utf8"

	"bog/internal/store"
)

const (
	// Allow form encoding of a filter from the listener's 1 MiB request target
	// plus the checkboxes, including percent escapes on previously literal bytes.
	timelineReportMaxBody = 4 << 20
	timelineReportMaxID   = 128
)

var (
	timelineReportTemplate = parseTimelineTemplate("timeline-report.html")
	errTimelineReportStale = errors.New("timeline results changed; search again and make a fresh selection")
)

func timelineReportRowID(position PagePosition) string {
	digest := positionDigest(position)
	return hex.EncodeToString(digest[:])
}

func parseTimelineReport(w http.ResponseWriter, r *http.Request, maxIDBytes int) (timelineView, PageFilter, map[string]struct{}, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, timelineReportMaxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		switch {
		case errors.As(err, &tooLarge):
			http.Error(w, "report form too large", http.StatusRequestEntityTooLarge)
		case r.Context().Err() != nil:
			writeQueryError(w, r.Context().Err())
		default:
			http.Error(w, "incomplete report form", http.StatusBadRequest)
		}
		return timelineView{}, PageFilter{}, nil, false
	}
	if len(body) != 0 {
		mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/x-www-form-urlencoded" {
			http.Error(w, "expected a URL-encoded report form", http.StatusUnsupportedMediaType)
			return timelineView{}, PageFilter{}, nil, false
		}
	}
	// Limit decoded entries and their map allocations before calling ParseQuery.
	if bytes.Count(body, []byte("&")) >= timelineMatchLimit+4 {
		http.Error(w, "too many report form fields", http.StatusBadRequest)
		return timelineView{}, PageFilter{}, nil, false
	}
	values, err := url.ParseQuery(string(body))
	if err != nil {
		http.Error(w, "invalid report form", http.StatusBadRequest)
		return timelineView{}, PageFilter{}, nil, false
	}
	rows := values["row"]
	if len(rows) == 0 {
		http.Error(w, "select at least one timeline entry", http.StatusBadRequest)
		return timelineView{}, PageFilter{}, nil, false
	}
	if len(rows) > timelineMatchLimit {
		http.Error(w, "too many selected timeline entries", http.StatusBadRequest)
		return timelineView{}, PageFilter{}, nil, false
	}
	delete(values, "row")
	view, filter, err := parseTimelineFilter(values)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return timelineView{}, PageFilter{}, nil, false
	}
	if !view.Searched {
		http.Error(w, "invalid filter", http.StatusBadRequest)
		return timelineView{}, PageFilter{}, nil, false
	}
	selected := make(map[string]struct{}, len(rows))
	for _, id := range rows {
		if id == "" || len(id) > maxIDBytes || !utf8.ValidString(id) {
			http.Error(w, "invalid selected row", http.StatusBadRequest)
			return timelineView{}, PageFilter{}, nil, false
		}
		selected[id] = struct{}{}
	}
	return view, filter, selected, true
}

func selectTimelineReportRows(snapshot timelineView, selected map[string]struct{}, work *store.QueryWork) ([]timelineRow, error) {
	rows := snapshot.Rows[:0]
	for _, row := range snapshot.Rows {
		if err := work.Charge(1 + cursorBlockWork(len(row.Position))); err != nil {
			return nil, err
		}
		id := snapshot.ReportRowID(row)
		if _, ok := selected[id]; ok {
			rows = append(rows, row)
			delete(selected, id)
		}
	}
	if len(selected) != 0 {
		return nil, errTimelineReportStale
	}
	return rows, nil
}

func writeTimelineReport(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Disposition", `attachment; filename="incident-report.html"`)
	writeTimelineHTML(w, body)
}

func writeTimelineReportError(w http.ResponseWriter, err error) {
	if errors.Is(err, errTimelineReportStale) {
		http.Error(w, err.Error(), http.StatusConflict)
	} else if err != nil {
		writeQueryError(w, err)
	}
}

func (a *API) timelineReport(w http.ResponseWriter, r *http.Request) {
	view, filter, selected, ok := parseTimelineReport(w, r, timelineReportMaxID)
	if !ok {
		return
	}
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
	budget := &a.initResources().response
	memory := queryReservation{budget: budget}
	defer memory.release()
	work := store.NewQueryWork(r.Context(), a.queryWorkBudget)

	deliver := func(snapshot timelineView) error {
		rows, err := selectTimelineReportRows(snapshot, selected, work)
		if err != nil {
			return err
		}
		body, err := a.prepareTimelineHTML(timelineReportTemplate, timelineView{Rows: rows}, &memory, work)
		if err != nil {
			writeTimelineRenderError(w, err)
			return nil
		}
		if err := r.Context().Err(); err != nil {
			return err
		}
		if projectCursorScopeFor(r.Context()).project != "" && !authorizeExportPublication(w, r) {
			return nil
		}
		writeTimelineReport(w, body)
		return nil
	}

	var err error
	if source, ok := a.captures.source.(TimelineWatchSource); ok && timelineWatchEnabled {
		window := &timelineWatchWindow{memory: queryReservation{budget: budget}}
		defer window.close()
		err = a.withTimelineWatchBaseline(r.Context(), source, view, filter, window, work, func(uint64) error {
			return deliver(window.view(view))
		})
	} else {
		err = a.withTimelinePages(r.Context(), view, filter, work, &memory, deliver)
	}
	writeTimelineReportError(w, err)
}
