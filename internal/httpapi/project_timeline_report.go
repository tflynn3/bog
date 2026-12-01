package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"bog/internal/store"
	"bog/internal/streampolicy"
)

const (
	projectTimelineReportPath      = projectTimelinePath + "/report"
	projectTimelineReportProjectID = 64 // Maximum project ID in the listener configuration.
	projectTimelineReportMaxID     = projectTimelineReportProjectID + 1 + 2*sha256.Size
)

// The prefix identifies the project for authorization. The digest binds the
// selection to the full combined position (project, timestamp, append ordinal).
func projectTimelineReportRowID(row timelineRow) string {
	return row.ProjectID() + "/" + timelineReportRowID(row.Position)
}

func projectTimelineReportProject(id string) (string, bool) {
	project, digest, ok := strings.Cut(id, "/")
	if !ok || len(project) == 0 || len(project) > projectTimelineReportProjectID || len(digest) != 2*sha256.Size {
		return "", false
	}
	var decoded [sha256.Size]byte
	if _, err := hex.Decode(decoded[:], []byte(digest)); err != nil {
		return "", false
	}
	return project, true
}

func (h *projectHandler) serveProjectTimelineReport(w http.ResponseWriter, r *http.Request, account string) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		projectError(w, r, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	queryAdmissionWithSlots(h.timeline.resources.querySlots, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.projectTimelineReport(w, r, account)
	})).ServeHTTP(w, r)
}

func (h *projectHandler) projectTimelineReport(w http.ResponseWriter, r *http.Request, account string) {
	view, filter, selected, ok := parseTimelineReport(w, r, projectTimelineReportMaxID)
	if !ok {
		return
	}
	exports := make(map[string]streampolicy.ExportAdmission)
	for id := range selected {
		project, ok := projectTimelineReportProject(id)
		if !ok {
			http.Error(w, "invalid selected row", http.StatusBadRequest)
			return
		}
		exports[project] = streampolicy.ExportAdmission{}
	}
	// Finish grant checks before looking at the window, so a stale selection
	// cannot hide a forbidden project or reveal whether its row exists.
	for project := range exports {
		scope := ProjectScope(project)
		_, searchErr := h.policy.AdmitQuery(account, scope)
		export, exportErr := h.policy.AdmitExport(account, scope)
		if searchErr != nil || exportErr != nil || h.projects[project].API == nil {
			projectError(w, r, "forbidden", http.StatusForbidden)
			return
		}
		exports[project] = export
	}

	projects := h.searchableProjects(account)
	release, ok := h.admitProjectSearches(w, r, projects)
	if !ok {
		return
	}
	defer release()
	view.Shared = true
	err := h.withProjectTimelineWindow(r.Context(), projects, view, filter,
		func(snapshot timelineView, memory *queryReservation, work *store.QueryWork) error {
			if err := work.Charge(uint64(len(selected)) * (1 + cursorBlockWork(projectTimelineReportMaxID))); err != nil {
				return err
			}
			rows, err := selectTimelineReportRows(snapshot, selected, work)
			if err != nil {
				return err
			}
			body, err := prepareTimelineHTML(timelineReportTemplate, timelineView{Shared: true, Rows: rows},
				memory, work, h.timeline.maxResponseBytes)
			if err != nil {
				writeTimelineRenderError(w, err)
				return nil
			}
			revision := h.policy.CurrentRevision()
			for _, export := range exports {
				_, searchErr := h.policy.AdmitQuery(export.Principal(), export.Scope())
				if searchErr != nil || h.policy.AuthorizeExportPublication(export) != nil {
					return streampolicy.ErrDenied
				}
			}
			if h.policy.CurrentRevision() != revision {
				return streampolicy.ErrDenied
			}
			if err := r.Context().Err(); err != nil {
				return err
			}
			writeTimelineReport(w, body)
			return nil
		})
	if errors.Is(err, streampolicy.ErrDenied) {
		projectError(w, r, "forbidden", http.StatusForbidden)
		return
	}
	writeTimelineReportError(w, err)
}
