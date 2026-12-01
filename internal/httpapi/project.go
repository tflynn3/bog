package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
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
	policy                *streampolicy.Engine
	accounts              map[string]ProjectAccount
	projects              map[string]ProjectHandlers
	ids                   []string
	browser               http.Handler
	status                InstallationStatusProvider
	backup                http.Handler
	timeline              *projectTimeline
	patternChangeEvidence PatternChangeEvidenceFactory
}

// ProjectAccount holds the startup credential and installation-wide permission.
// Project grants are checked independently by the policy engine.
type ProjectAccount struct {
	PasswordDigest [sha256.Size]byte
	Monitor        bool
	Backup         bool
}

// ProjectHandlers serves one retained project's API and live subscriptions.
type ProjectHandlers struct {
	API               *API
	Tail              http.Handler
	WriteAdmission    ProjectWriteAdmission
	SearchAdmission   ProjectAdmission
	MappingController MappingController
}

// NewProjectHandler exposes the exact shared-mode routes. The engine's
// startup policy must explicitly use identity redaction and no masking.
func NewProjectHandler(policy *streampolicy.Engine, credentials map[string][sha256.Size]byte, projects map[string]ProjectHandlers) http.Handler {
	accounts := make(map[string]ProjectAccount, len(credentials))
	for name, digest := range credentials {
		accounts[name] = ProjectAccount{PasswordDigest: digest}
	}
	return NewProjectHandlerWithStatus(policy, accounts, projects, nil)
}

// NewProjectHandlerWithStatus also exposes installation status to monitors.
func NewProjectHandlerWithStatus(policy *streampolicy.Engine, accounts map[string]ProjectAccount, projects map[string]ProjectHandlers, status InstallationStatusProvider) http.Handler {
	return newProjectHandler(policy, accounts, projects, status)
}

// NewProjectHandlerWithTimeline serves the shared incident timeline using the
// same admission pool and per-request limits as the individual project APIs.
func NewProjectHandlerWithTimeline(policy *streampolicy.Engine, accounts map[string]ProjectAccount, projects map[string]ProjectHandlers,
	status InstallationStatusProvider, resources *ProjectResources, maxResponseBytes int, workBudget uint64,
) http.Handler {
	return NewProjectHandlerWithBackup(policy, accounts, projects, status, resources, maxResponseBytes, workBudget, nil)
}

// NewProjectHandlerWithBackup adds installation backup to the shared routes.
func NewProjectHandlerWithBackup(policy *streampolicy.Engine, accounts map[string]ProjectAccount, projects map[string]ProjectHandlers,
	status InstallationStatusProvider, resources *ProjectResources, maxResponseBytes int, workBudget uint64, backup http.Handler,
) http.Handler {
	return NewProjectHandlerWithPatternChangeEvidence(policy, accounts, projects, status, resources, maxResponseBytes, workBudget, backup, nil)
}

// NewProjectHandlerWithPatternChangeEvidence configures optional evidence for
// shared pattern comparisons alongside the other shared timeline routes.
func NewProjectHandlerWithPatternChangeEvidence(policy *streampolicy.Engine, accounts map[string]ProjectAccount, projects map[string]ProjectHandlers,
	status InstallationStatusProvider, resources *ProjectResources, maxResponseBytes int, workBudget uint64, backup http.Handler,
	evidence PatternChangeEvidenceFactory,
) http.Handler {
	h := newProjectHandler(policy, accounts, projects, status)
	h.backup = backup
	h.timeline = &projectTimeline{resources: resources, maxResponseBytes: maxResponseBytes, workBudget: workBudget}
	h.patternChangeEvidence = evidence
	return h
}

func newProjectHandler(policy *streampolicy.Engine, accounts map[string]ProjectAccount, projects map[string]ProjectHandlers, status InstallationStatusProvider) *projectHandler {
	return &projectHandler{
		policy: policy, accounts: maps.Clone(accounts), projects: maps.Clone(projects),
		ids: slices.Sorted(maps.Keys(projects)), browser: NewBrowserHandler(nil), status: status,
	}
}

type projectPermission uint8

const (
	projectSend projectPermission = iota
	projectSearch
	projectExport
	projectReport
	projectManageMappings
)

var projectRoutes = map[string]projectPermission{
	"/":                       projectSearch,
	"/ingest":                 projectSend,
	"/query":                  projectSearch,
	"/events":                 projectSearch,
	patternsPath:              projectSearch,
	patternsRowsPath:          projectSearch,
	"/tail":                   projectSearch,
	"/timeline":               projectSearch,
	"/timeline/watch":         projectSearch,
	"/export":                 projectExport,
	"/timeline/report":        projectReport,
	projectMappingPath:        projectManageMappings,
	projectMappingStatusPath:  projectManageMappings,
	projectMappingPreviewPath: projectSearch,
}

func (h *projectHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	canonical := r.URL.EscapedPath() == path
	if canonical && path == "/healthz" && r.Method == http.MethodGet {
		health(w, r)
		return
	}
	name, password, basic := r.BasicAuth()
	account, known := h.accounts[name]
	supplied := sha256.Sum256([]byte(password))
	matches := subtle.ConstantTimeCompare(supplied[:], account.PasswordDigest[:]) == 1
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
		h.listProjects(w, r, name, account.Monitor)
		return
	case "/backups":
		if h.backup == nil {
			http.NotFound(w, r)
		} else if !account.Backup {
			projectError(w, r, "forbidden", http.StatusForbidden)
		} else {
			h.backup.ServeHTTP(w, r)
		}
		return
	case "/statusz":
		h.serveInstallationStatus(w, r, account.Monitor)
		return
	case projectTimelinePath:
		if h.timeline != nil {
			h.serveProjectTimeline(w, r, name)
			return
		}
	case projectTimelineCountsPath:
		if h.timeline != nil {
			h.serveProjectTimelineCounts(w, r, name)
			return
		}
	case projectTimelineChangesPath:
		if h.timeline != nil {
			h.serveProjectTimelineChanges(w, r, name)
			return
		}
	case projectTimelineCountLinesPath:
		if h.timeline != nil {
			h.serveProjectTimelineCountLines(w, r, name)
			return
		}
	case projectTimelineReportPath:
		if h.timeline != nil {
			h.serveProjectTimelineReport(w, r, name)
			return
		}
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
	case projectManageMappings:
		err = h.policy.AuthorizeMappingControl(name, scope)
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
		if project.API.hasPatternsPage() {
			r = r.WithContext(context.WithValue(ctx, browserPatternsKey{}, true))
		}
		h.browser.ServeHTTP(w, r)
	case "/ingest":
		project.API.ingestBatch(w, r, project.WriteAdmission, func(ctx context.Context, rows []store.Row) error {
			return checkIdentityIngest(ctx, admission, rows)
		})
	case "/tail":
		if project.Tail == nil {
			http.NotFound(w, r)
			return
		}
		project.Tail.ServeHTTP(w, r)
	case projectMappingPath:
		serveProjectMappingApply(w, r, project.MappingController)
	case projectMappingStatusPath:
		serveProjectMappingStatus(w, r, project.MappingController)
	default:
		if route == projectMappingPreviewPath && !requireProjectMappingMethod(w, r, http.MethodPost) {
			return
		}
		if project.SearchAdmission != nil {
			r = r.WithContext(context.WithValue(ctx, projectSearchAdmissionKey{}, project.SearchAdmission))
		}
		project.API.ServeHTTP(w, r)
	}
}

func projectError(w http.ResponseWriter, r *http.Request, message string, status int) {
	closeProjectConnectionForUnreadBody(w, r)
	http.Error(w, message, status)
}

func closeProjectConnectionForUnreadBody(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength != 0 {
		// Return denials without net/http draining an unread request body.
		w.Header().Set("Connection", "close")
	}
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
