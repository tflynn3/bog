package httpapi

import (
	"context"
	"errors"
	"log"
	"net/http"

	"bog/internal/store"
)

const projectTimelinePath = "/projects/timeline"

type projectTimeline struct {
	resources        *ProjectResources
	maxResponseBytes int
	workBudget       uint64
}

func (h *projectHandler) searchableProjects(account string) []string {
	var ids []string
	for _, id := range h.ids {
		if _, err := h.policy.AdmitQuery(account, ProjectScope(id)); err == nil && h.projects[id].API != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

func (h *projectHandler) serveProjectTimeline(w http.ResponseWriter, r *http.Request, account string) {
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

	view, filter, err := parseTimelineQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	view.Shared, view.Prefix, view.CanReport = true, "/projects", false
	if view.Searched {
		view.ReportProjects = make(map[string]bool, len(projects))
		for _, id := range projects {
			if _, err := h.policy.AdmitExport(account, ProjectScope(id)); err == nil {
				view.ReportProjects[id] = true
			}
		}
		view.CanReport = len(view.ReportProjects) != 0
	}
	render := func(view timelineView, memory *queryReservation, work *store.QueryWork) error {
		body, err := prepareTimelineHTML(timelineTemplate, view, memory, work, h.timeline.maxResponseBytes)
		if err != nil {
			writeTimelineRenderError(w, err)
			return nil
		}
		if err := r.Context().Err(); err != nil {
			return err
		}
		writeTimelineHTML(w, body)
		return nil
	}
	if !view.Searched {
		memory := queryReservation{budget: &h.timeline.resources.queries.response}
		defer memory.release()
		if err := render(view, &memory, store.NewQueryWork(r.Context(), h.timeline.workBudget)); err != nil {
			writeQueryError(w, err)
		}
		return
	}
	queryAdmissionWithSlots(h.timeline.resources.querySlots, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, ok := h.admitProjectSearches(w, r, projects)
		if !ok {
			return
		}
		defer release()
		if err := h.withProjectTimelineWindow(r.Context(), projects, view, filter, render); err != nil {
			writeQueryError(w, err)
		}
	})).ServeHTTP(w, r)
}

// withProjectTimelineWindow assembles an owned, ordered window from projects
// already authorized for search. The caller holds one shared query slot and
// search admission for every project in the window.
// The callback runs only after all scans and releases succeed. It borrows
// the rows and can charge preparation and delivery to the same reservations
// and work budget. The rows must not escape the callback.
func (h *projectHandler) withProjectTimelineWindow(ctx context.Context, projects []string, view timelineView, filter PageFilter,
	use func(timelineView, *queryReservation, *store.QueryWork) error,
) error {
	resources := h.timeline.resources.queries
	window := timelineWatchWindow{memory: queryReservation{budget: &resources.response}}
	defer window.close()
	work := store.NewQueryWork(ctx, h.timeline.workBudget)
	for _, id := range projects {
		source, ok := h.projects[id].API.captures.source.(TimelineWatchSource)
		if !ok {
			return errPageSourceContract
		}
		if err := scanProjectTimeline(ctx, resources, source, id, &window, view, filter, work); err != nil {
			return err
		}
	}
	if err := work.Charge(); err != nil {
		return err
	}
	return use(window.view(view), &window.memory, work)
}

func scanProjectTimeline(ctx context.Context, resources *queryResources, source TimelineWatchSource,
	id string, window *timelineWatchWindow, view timelineView, filter PageFilter, work *store.QueryWork,
) (err error) {
	if err := resources.reserveSharedCapture(); err != nil {
		return err
	}
	defer resources.releaseSharedCapture()
	capture, err := source.OpenTimelineWatch(ctx, work)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := capture.Close(); closeErr != nil {
			log.Printf("release shared timeline capture for project %q: %v", id, closeErr)
			err = errors.Join(err, closeErr)
		}
	}()
	scan := queryReservation{budget: &resources.scan}
	defer scan.release()
	if err := scan.grow(capture.ScanBytes(true)); err != nil {
		return err
	}
	return window.baselineProject(ctx, capture, filter, view, work, id)
}
