package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"html/template"
	"log"
	"maps"
	"net/http"
	"slices"
	"strings"

	"bog/internal/store"
	"bog/internal/streampolicy"
)

// NewProjectQueryResources gives all project APIs one pool for query and
// ingest admission. Each API still owns its cursor key and registry.
func NewProjectQueryResources(limits QueryResourceLimits, concurrency int, onUncertainAppend func()) *ProjectResources {
	resources := newQueryResources(limits)
	resources.requireScanBound = true
	resources.sharedCaptures = make(chan struct{}, min(limits.Captures, maxQueryCaptures))
	return &ProjectResources{
		queries: resources, querySlots: make(chan struct{}, concurrency),
		ingestSlots: make(chan struct{}, 4),
		ingestBytes: queryByteBudget{limit: 36 << 20, err: errors.New("ingest capacity exhausted")},
		uncertainAppend: func() {
			onUncertainAppend()
			// The request's commit outcome is unknown, so close its connection.
			panic(http.ErrAbortHandler)
		},
	}
}

// ProjectResources is the common admission pool for a shared listener.
type ProjectResources struct {
	queries         *queryResources
	querySlots      chan struct{}
	ingestSlots     chan struct{}
	ingestBytes     queryByteBudget
	uncertainAppend func()
}

// ProjectScope selects one stream within this installation's policy authority.
func ProjectScope(id string) streampolicy.Scope {
	return streampolicy.Scope{TenantID: "local", StreamID: id}
}

type projectHandler struct {
	policy      *streampolicy.Engine
	credentials map[string][sha256.Size]byte
	projects    map[string]ProjectHandlers
	ids         []string
	browser     http.Handler
}

// ProjectHandlers serves one retained project's API and live subscriptions.
type ProjectHandlers struct {
	API  *API
	Tail http.Handler
}

// NewProjectHandler exposes the exact shared-mode routes. The engine's
// startup policy must explicitly use identity redaction and no masking.
func NewProjectHandler(policy *streampolicy.Engine, credentials map[string][sha256.Size]byte, projects map[string]ProjectHandlers) http.Handler {
	return &projectHandler{
		policy: policy, credentials: maps.Clone(credentials), projects: maps.Clone(projects),
		ids: slices.Sorted(maps.Keys(projects)), browser: NewBrowserHandler(nil),
	}
}

type projectPermission uint8

const (
	projectSend projectPermission = iota
	projectSearch
	projectExport
	projectReport
)

var projectRoutes = map[string]projectPermission{
	"/":                projectSearch,
	"/ingest":          projectSend,
	"/query":           projectSearch,
	"/events":          projectSearch,
	"/tail":            projectSearch,
	"/timeline":        projectSearch,
	"/timeline/watch":  projectSearch,
	"/export":          projectExport,
	"/timeline/report": projectReport,
}

func (h *projectHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	canonical := r.URL.EscapedPath() == path
	if canonical && path == "/healthz" && r.Method == http.MethodGet {
		health(w, r)
		return
	}
	name, password, basic := r.BasicAuth()
	expected, known := h.credentials[name]
	supplied := sha256.Sum256([]byte(password))
	matches := subtle.ConstantTimeCompare(supplied[:], expected[:]) == 1
	if !basic || !known || !matches {
		w.Header().Set("WWW-Authenticate", `Basic realm="Bog", charset="UTF-8"`)
		projectError(w, r, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !canonical {
		http.NotFound(w, r)
		return
	}
	switch path {
	case "/healthz":
		health(w, r)
		return
	case "/":
		h.listProjects(w, r, name)
		return
	case "/ui/search.js", "/ui/events.js", "/ui/style.css", "/ui/live.js", "/ui/timeline-watch.js":
		h.browser.ServeHTTP(w, r)
		return
	}
	projectPath, prefixed := strings.CutPrefix(path, "/projects/")
	id, suffix, hasRoute := strings.Cut(projectPath, "/")
	route := "/" + suffix
	permission, recognized := projectRoutes[route]
	if !prefixed || !hasRoute || id == "" || !recognized {
		http.NotFound(w, r)
		return
	}

	project := h.projects[id]
	scope := ProjectScope(id)
	var admission streampolicy.IngestAdmission
	var err error
	switch permission {
	case projectSend:
		admission, err = h.policy.AdmitIngest(name, scope)
	case projectSearch, projectReport:
		_, err = h.policy.AdmitQuery(name, scope)
	}
	if err != nil || project.API == nil {
		projectError(w, r, "forbidden", http.StatusForbidden)
		return
	}

	ctx := context.WithValue(r.Context(), projectCursorScopeKey{}, projectCursorScope{
		account: name, project: id, export: permission == projectExport,
	})
	requiresExport := permission == projectExport || permission == projectReport
	// A timeline view uses the optional grant to render its report controls.
	if requiresExport || route == "/timeline" || route == timelineWatchPath {
		export, err := h.policy.AdmitExport(name, scope)
		if err == nil {
			ctx = context.WithValue(ctx, projectExportAccessKey{}, projectExportAccess{h.policy, export})
		} else if requiresExport {
			projectError(w, r, "forbidden", http.StatusForbidden)
			return
		}
	}
	r = r.WithContext(ctx)
	localURL := *r.URL
	localURL.Path, localURL.RawPath = route, ""
	// Pagination measures RequestURI with the original project prefix.
	r.URL = &localURL

	switch route {
	case "/":
		h.browser.ServeHTTP(w, r)
	case "/ingest":
		project.API.ingestBatch(w, r, func(ctx context.Context, rows []store.Row) error {
			return checkIdentityIngest(ctx, admission, rows)
		})
	case "/tail":
		if project.Tail == nil {
			http.NotFound(w, r)
			return
		}
		project.Tail.ServeHTTP(w, r)
	default:
		project.API.ServeHTTP(w, r)
	}
}

var projectListPage = template.Must(template.New("projects").Parse(`<!doctype html>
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
    {{if .}}<ul>{{range .}}
      <li><a href="/projects/{{.}}/">{{.}}</a></li>{{end}}
    </ul>{{else}}<p>No projects available.</p>{{end}}
  </main>
</body>
</html>
`))

func (h *projectHandler) listProjects(w http.ResponseWriter, r *http.Request, name string) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var ids []string
	for _, id := range h.ids {
		if _, err := h.policy.AdmitQuery(name, ProjectScope(id)); err == nil && h.projects[id].API != nil {
			ids = append(ids, id)
		}
	}
	var body bytes.Buffer
	if err := projectListPage.Execute(&body, ids); err != nil {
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

func projectError(w http.ResponseWriter, r *http.Request, message string, status int) {
	if r.ContentLength != 0 {
		// Return denials without net/http draining an unread request body.
		w.Header().Set("Connection", "close")
	}
	http.Error(w, message, status)
}

func checkIdentityIngest(ctx context.Context, admission streampolicy.IngestAdmission, rows []store.Row) error {
	lines := make([]string, len(rows))
	for i, row := range rows {
		lines[i] = row.Line
	}
	redacted, err := admission.RedactBatch(ctx, lines)
	if err != nil {
		return err
	}
	// The already-validated bytes encode exactly these rows. Refuse writes if
	// the admitted transformation would require rebuilding the durable batch.
	for i, row := range rows {
		if redacted[i] != row.Line {
			return streampolicy.ErrRedactionUnavailable
		}
	}
	return nil
}
