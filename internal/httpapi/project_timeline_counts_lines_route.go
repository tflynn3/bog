package httpapi

import (
	"html/template"
	"net/http"
	"net/url"
	"slices"

	"bog/internal/store"
)

var timelineCountLinesTemplate = template.Must(template.New("timeline-counts-lines.html").
	Funcs(template.FuncMap{
		"rawChunks":        timelineRawChunks,
		"rawContainsNUL":   timelineRawContainsNUL,
		"rawPayloadChunks": timelineRawPayloadChunks,
	}).
	ParseFS(browserAssets, "browser/timeline-counts-lines.html"))

func (h *projectHandler) serveProjectTimelineCountLines(w http.ResponseWriter, r *http.Request, account string) {
	w.Header().Set("Cache-Control", "no-store")
	projects := h.searchableProjects(account)
	if len(projects) == 0 {
		projectError(w, r, "forbidden", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		projectError(w, r, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, "invalid query", http.StatusBadRequest)
		return
	}
	cell, req, err := parseTimelineCountCell(q)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if cell.group == timelineCountProject {
		i, ok := slices.BinarySearch(projects, cell.series.Text)
		if !ok {
			projectError(w, r, "forbidden", http.StatusForbidden)
			return
		}
		projects = projects[i : i+1]
	}

	queryAdmissionWithSlots(h.timeline.resources.querySlots, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, ok := h.admitProjectSearches(w, r, projects)
		if !ok {
			return
		}
		defer release()

		memory := queryReservation{budget: &h.timeline.resources.queries.response}
		defer memory.release()
		work := store.NewQueryWork(r.Context(), h.timeline.workBudget)
		lines := timelineCountLines{memory: &memory, work: work}
		for _, id := range projects {
			if err := h.scanProjectEvents(r.Context(), id, req, work, lines.visitor(cell, id)); err != nil {
				writeEventSourceError(w, err)
				return
			}
		}
		body, err := h.prepareTimelineCountLines(lines)
		if err != nil {
			writeTimelineRenderError(w, err)
			return
		}
		writeTimelineHTML(w, body)
	})).ServeHTTP(w, r)
}

func (h *projectHandler) prepareTimelineCountLines(lines timelineCountLines) ([]byte, error) {
	view := struct {
		Rows            []timelineCountLine
		Total           uint64
		Truncated       bool
		RestoreRawLines bool
	}{Rows: lines.rows, Total: lines.total, Truncated: lines.total > uint64(len(lines.rows))}

	var maxChunk int
	for _, row := range lines.rows {
		line := row.Raw.Line
		// Cover NUL checks in the renderer and template and the raw line
		// encoding pass, in addition to the bytes charged by timelineBuffer.
		if err := lines.work.Charge(1, 3*queryDeliveryWork(len(line))); err != nil {
			return nil, err
		}
		view.RestoreRawLines = view.RestoreRawLines || timelineRawContainsNUL(line)
		maxChunk = max(maxChunk, min(timelineRawChunkBytes, len(line)))
	}
	scratch := queryReservation{budget: lines.memory.budget}
	if err := scratch.grow(8192 + 20*uint64(maxChunk)); err != nil {
		return nil, err
	}
	defer scratch.release()

	body := timelineBuffer{limit: h.timeline.maxResponseBytes, memory: lines.memory, work: lines.work}
	if err := timelineCountLinesTemplate.Execute(&body, view); err != nil {
		return nil, err
	}
	scratch.release()
	if err := lines.work.Charge(queryDeliveryWork(len(body.data))); err != nil {
		return nil, err
	}
	return body.data, nil
}
