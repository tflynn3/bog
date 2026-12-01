package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"bog/internal/ingest"
)

const (
	projectMappingPath        = "/ocsf-mappings"
	projectMappingStatusPath  = projectMappingPath + "/status"
	projectMappingPreviewPath = projectMappingPath + "/preview"
)

// MappingController serves a single project's apply and status routes. Its
// methods must be safe for concurrent calls.
type MappingController interface {
	// StartMappingBuild returns nil once the build is accepted and visible
	// through MappingStatus. The accepted build outlives the request context.
	// Returning an error leaves any running build and active mapping intact.
	StartMappingBuild(context.Context, MappingCandidate) error
	MappingStatus(context.Context) (MappingStatus, error)
}

// MappingCandidate is a complete validated mapping document. The controller
// may retain its original JSON for publication and its immutable projector for
// building indexes. Treat the JSON as read-only.
type MappingCandidate struct {
	JSON      []byte
	Projector *ingest.EventProjector
}

// MappingBuildState describes the latest mapping build for a project.
type MappingBuildState string

const (
	// MappingBuilding spans acceptance through publication.
	MappingBuilding MappingBuildState = "building"
	// MappingReady means the active mapping is searchable for retained and
	// incoming events.
	MappingReady MappingBuildState = "ready"
	// MappingFailed reports a failed build with the prior mapping still active.
	MappingFailed MappingBuildState = "failed"
)

// MappingStatus is a point-in-time view of a project's mapping build.
type MappingStatus struct {
	State MappingBuildState `json:"state"`
}

// MappingControlError identifies a controller refusal that HTTP can translate.
type MappingControlError string

func (e MappingControlError) Error() string { return string(e) }

const (
	ErrMappingBuildBusy   MappingControlError = "mapping build already in progress"
	ErrMappingUnavailable MappingControlError = "mapping controller unavailable"
)

func serveProjectMappingApply(w http.ResponseWriter, r *http.Request, controller MappingController) {
	if !requireProjectMappingMethod(w, r, http.MethodPut) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, ingest.MaxMappingBytes))
	if err != nil {
		projectError(w, r, "invalid OCSF mappings", http.StatusBadRequest)
		return
	}
	projector, err := ingest.CompileEventMappings(data)
	if err != nil {
		projectError(w, r, "invalid OCSF mappings", http.StatusBadRequest)
		return
	}
	if controller == nil {
		writeMappingControlError(w, r, ErrMappingUnavailable)
		return
	}
	if err := controller.StartMappingBuild(r.Context(), MappingCandidate{JSON: data, Projector: projector}); err != nil {
		writeMappingControlError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func serveProjectMappingStatus(w http.ResponseWriter, r *http.Request, controller MappingController) {
	if !requireProjectMappingMethod(w, r, http.MethodGet) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if controller == nil {
		writeMappingControlError(w, r, ErrMappingUnavailable)
		return
	}
	status, err := controller.MappingStatus(r.Context())
	if err != nil {
		writeMappingControlError(w, r, err)
		return
	}
	closeProjectConnectionForUnreadBody(w, r)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if err := json.NewEncoder(w).Encode(status); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func requireProjectMappingMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	projectError(w, r, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func writeMappingControlError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrMappingBuildBusy):
		projectError(w, r, ErrMappingBuildBusy.Error(), http.StatusConflict)
	case errors.Is(err, ErrMappingUnavailable):
		projectError(w, r, ErrMappingUnavailable.Error(), http.StatusServiceUnavailable)
	default:
		projectError(w, r, "mapping control failed", http.StatusInternalServerError)
	}
}
