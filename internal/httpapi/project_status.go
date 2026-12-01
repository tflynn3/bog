package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"html/template"
	"io/fs"
	"log"
	"net/http"
	"strconv"
	"time"
)

type RawSearchStatus string

const (
	RawSearchReady     RawSearchStatus   = "ready"
	RawSearchNotReady  RawSearchStatus   = "not_ready"
	EventSearchPartial EventSearchStatus = "partial"
)

// InstallationStatus reports readiness across the projects and process-wide
// measurements. A nil byte count represents an unavailable measurement.
type InstallationStatus struct {
	WriteStatus               WriteStatus              `json:"write_status"`
	RawSearchStatus           RawSearchStatus          `json:"raw_search_status"`
	EventSearchStatus         EventSearchStatus        `json:"event_search_status"`
	FilesystemAvailableBytes  *uint64                  `json:"filesystem_available_bytes"`
	ResidentMemoryBytes       *uint64                  `json:"resident_memory_bytes"`
	ResidentMemoryBudgetBytes uint64                   `json:"resident_memory_budget_bytes"`
	ProjectLimits             map[string]ProjectLimits `json:"project_limits,omitempty"`
	BackupSchedule            *BackupScheduleStatus    `json:"backup_schedule"`
	FileFollowErrors          []FileFollowError        `json:"file_follow_errors"`
}

// BackupScheduleStatus tracks the two most recent outcomes independently.
// A nil record means that outcome has yet to occur.
type BackupScheduleStatus struct {
	LatestVerified *VerifiedBackupStatus `json:"latest_verified"`
	LatestFailure  *FailedBackupStatus   `json:"latest_failure"`
}

type VerifiedBackupStatus struct {
	Name          string    `json:"name"`
	Rows          uint64    `json:"rows"`
	RecoveryPoint string    `json:"recovery_point"`
	VerifiedAt    time.Time `json:"verified_at"`
}

type FailedBackupStatus struct {
	Name     string    `json:"name"`
	FailedAt time.Time `json:"failed_at"`
	Reason   string    `json:"reason"`
}

// ProjectLimits reports the usage of the project's admission pools.
type ProjectLimits struct {
	Writes   ProjectAdmissionStatus `json:"writes"`
	Searches ProjectAdmissionStatus `json:"searches"`
}

// ProjectAdmissionStatus is a point-in-time admission snapshot. A nil
// Limit represents an uncapped project.
type ProjectAdmissionStatus struct {
	Limit    *int   `json:"limit"`
	InFlight int    `json:"in_flight"`
	AtLimit  bool   `json:"at_limit"`
	Refused  uint64 `json:"refused"`
}

type ProjectWriteStatus = ProjectAdmissionStatus

// InstallationStatusProvider gathers one snapshot for either shared view.
type InstallationStatusProvider func(context.Context) (InstallationStatus, error)

func (h *projectHandler) serveInstallationStatus(w http.ResponseWriter, r *http.Request, monitor bool) {
	if h.status == nil {
		http.NotFound(w, r)
		return
	}
	if !monitor {
		projectError(w, r, "forbidden", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		projectError(w, r, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	snapshot, err := h.status(r.Context())
	if err != nil {
		http.Error(w, "installation status unavailable", http.StatusServiceUnavailable)
		return
	}
	if snapshot.FileFollowErrors == nil {
		snapshot.FileFollowErrors = []FileFollowError{}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if err := json.NewEncoder(w).Encode(snapshot); err != nil {
		panic(http.ErrAbortHandler)
	}
}

var projectListPage = parseProjectListPage()

func formatBackupTime(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

func parseProjectListPage() *template.Template {
	page := template.Must(template.New("projects").Funcs(template.FuncMap{"backupTime": formatBackupTime}).Parse(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Projects | Bog</title>
  <link rel="icon" href="data:,">
  <link rel="stylesheet" href="/ui/style.css">
</head>
<body>
  <main>
    <h1>Projects</h1>
    {{if .Timeline}}<nav><a href="/projects/timeline">Incident timeline</a></nav>{{end}}
    {{if .Projects}}<ul>{{range .Projects}}
      <li><a href="/projects/{{.}}/">{{.}}</a></li>{{end}}
    </ul>{{else}}<p>No projects available.</p>{{end}}
    {{with .Status}}<section id="installation-status" aria-labelledby="installation-status-heading">
      <h2 id="installation-status-heading">Installation status</h2>
      <dl class="database-status">
        <dt>Writes</dt><dd id="write-status"{{if .DiskFull}} data-warning=""{{end}}>{{.Write}}</dd>
        <dt>Raw search</dt><dd id="raw-search-status">{{.RawSearch}}</dd>
        <dt>OCSF search</dt><dd id="event-search-status">{{.EventSearch}}</dd>
        <dt>Filesystem available (bytes)</dt><dd id="filesystem-available-bytes">{{.Available}}</dd>
        <dt>Resident memory (bytes)</dt><dd id="resident-memory-bytes">{{.RSS}}</dd>
        <dt>Resident memory budget (bytes)</dt><dd id="resident-memory-budget-bytes">{{.Budget}}</dd>
      </dl>
    </section>{{block "projectLimits" .ProjectLimits}}{{end}}
    {{with .BackupSchedule}}{{block "projectBackupStatus" .}}{{end}}{{end}}{{end}}
  </main>
</body>
</html>
`))
	for _, path := range []string{"browser/project-limits.html", "browser/project-backup-status.html"} {
		fragment, err := browserAssets.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			panic(err)
		}
		template.Must(page.Parse(string(fragment)))
	}
	return page
}

type installationStatusView struct {
	Write, RawSearch, EventSearch, Available, RSS, Budget string
	DiskFull                                              bool
	ProjectLimits                                         map[string]ProjectLimits
	BackupSchedule                                        *BackupScheduleStatus
}

func renderInstallationStatus(snapshot InstallationStatus) *installationStatusView {
	view := &installationStatusView{
		Write: browserWriteStatus(snapshot.WriteStatus), RawSearch: unavailable, EventSearch: unavailable,
		Available: browserByteCount(snapshot.FilesystemAvailableBytes), RSS: browserByteCount(snapshot.ResidentMemoryBytes),
		Budget: strconv.FormatUint(snapshot.ResidentMemoryBudgetBytes, 10), DiskFull: snapshot.WriteStatus == WriteDiskFull,
		ProjectLimits:  snapshot.ProjectLimits,
		BackupSchedule: snapshot.BackupSchedule,
	}
	switch snapshot.RawSearchStatus {
	case RawSearchReady:
		view.RawSearch = "Ready"
	case RawSearchNotReady:
		view.RawSearch = "Not ready"
	}
	switch snapshot.EventSearchStatus {
	case EventSearchReady:
		view.EventSearch = "Ready"
	case EventSearchPartial:
		view.EventSearch = "Available in some projects"
	case EventSearchRecovering:
		view.EventSearch = "Event index recovering"
	}
	return view
}

func (h *projectHandler) listProjects(w http.ResponseWriter, r *http.Request, name string, monitor bool) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var page struct {
		Projects []string
		Status   *installationStatusView
		Timeline bool
	}
	page.Projects = h.searchableProjects(name)
	page.Timeline = h.timeline != nil && len(page.Projects) != 0
	if monitor && h.status != nil {
		snapshot, err := h.status(r.Context())
		if err != nil {
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "installation status unavailable", http.StatusServiceUnavailable)
			return
		}
		page.Status = renderInstallationStatus(snapshot)
	}
	var body bytes.Buffer
	if err := projectListPage.Execute(&body, page); err != nil {
		log.Printf("render project list: %v", err)
		http.Error(w, "project list unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if _, err := w.Write(body.Bytes()); err != nil {
		log.Printf("serve project list: %v", err)
	}
}
