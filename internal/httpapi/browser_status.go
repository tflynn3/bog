package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
)

type WriteStatus string

const (
	WriteReady    WriteStatus = "ready"
	WriteNotReady WriteStatus = "not_ready"
	WriteDiskFull WriteStatus = "disk_full"
)

type EventSearchStatus string

const (
	EventSearchReady      EventSearchStatus = "ready"
	EventSearchRecovering EventSearchStatus = "recovering"
	EventSearchDisabled   EventSearchStatus = "disabled"
)

// DatabaseStatus contains the observations shared by the browser page and
// /statusz. A nil byte count represents an unavailable measurement.
type DatabaseStatus struct {
	Health                      string            `json:"health"`
	WriteStatus                 WriteStatus       `json:"write_status"`
	ActiveWriteDirectory        string            `json:"active_write_directory,omitempty"`
	EventSearchStatus           EventSearchStatus `json:"event_search_status"`
	FilesystemAvailableBytes    *uint64           `json:"filesystem_available_bytes"`
	DataDirectoryAllocatedBytes *uint64           `json:"data_directory_allocated_bytes"`
	ResidentMemoryBytes         *uint64           `json:"resident_memory_bytes"`
	ResidentMemoryBudgetBytes   uint64            `json:"resident_memory_budget_bytes"`
}

// BrowserStatus adds byte totals from the selected checkpoint generation.
type BrowserStatus struct {
	Database               DatabaseStatus
	CheckpointDecodedBytes uint64
	CheckpointStoredBytes  uint64
}

// BrowserStatusProvider gathers status for one request.
type BrowserStatusProvider func(context.Context) (BrowserStatus, error)

func (h browserHandler) serveStatusJSON(w http.ResponseWriter, r *http.Request) {
	serveDatabaseStatus(w, r, h.status, nil)
}

// NewDatabaseStatusHandler serves standalone /statusz with a read-only
// snapshot of paused file followers.
func NewDatabaseStatusHandler(status BrowserStatusProvider, fileFollowErrors func() []FileFollowError) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveDatabaseStatus(w, r, status, fileFollowErrors)
	})
}

func serveDatabaseStatus(w http.ResponseWriter, r *http.Request, provide BrowserStatusProvider, fileFollowErrors func() []FileFollowError) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	status, err := provide(r.Context())
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	snapshot := struct {
		DatabaseStatus
		FileFollowErrors []FileFollowError `json:"file_follow_errors"`
	}{DatabaseStatus: status.Database}
	if fileFollowErrors != nil {
		snapshot.FileFollowErrors = fileFollowErrors()
	}
	if snapshot.FileFollowErrors == nil {
		snapshot.FileFollowErrors = []FileFollowError{}
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(snapshot); err != nil {
		panic(http.ErrAbortHandler)
	}
}

const unavailable = "Unavailable"

type browserStatusView struct {
	Health, Write, EventSearch, Compression, RSS, Budget, Allocated, Available string
	DiskFull                                                                   bool
	ActiveDirectory                                                            string
}

func renderBrowserStatus(snapshot *BrowserStatus) browserStatusView {
	view := browserStatusView{
		Health: unavailable, Write: unavailable, EventSearch: unavailable, Compression: unavailable,
		RSS: unavailable, Budget: unavailable, Allocated: unavailable, Available: unavailable,
	}
	if snapshot == nil {
		return view
	}
	db := snapshot.Database
	view.ActiveDirectory = db.ActiveWriteDirectory
	if db.Health == "online" {
		view.Health = "Online"
	}
	view.Write = browserWriteStatus(db.WriteStatus)
	view.DiskFull = db.WriteStatus == WriteDiskFull
	switch db.EventSearchStatus {
	case EventSearchReady:
		view.EventSearch = "Ready"
	case EventSearchRecovering:
		view.EventSearch = "Event index recovering. Raw search is available."
	case EventSearchDisabled:
		view.EventSearch = "OCSF disabled"
	}
	view.RSS = browserByteCount(db.ResidentMemoryBytes)
	view.Budget = strconv.FormatUint(db.ResidentMemoryBudgetBytes, 10)
	view.Allocated = browserByteCount(db.DataDirectoryAllocatedBytes)
	view.Available = browserByteCount(db.FilesystemAvailableBytes)

	decoded, stored := snapshot.CheckpointDecodedBytes, snapshot.CheckpointStoredBytes
	switch {
	case decoded == 0 && stored == 0:
		view.Compression = "No checkpoint yet"
	case decoded > 0 && stored > 0:
		view.Compression = fmt.Sprintf("%.2f", float64(decoded)/float64(stored))
	}
	return view
}

func browserWriteStatus(status WriteStatus) string {
	switch status {
	case WriteDiskFull:
		return "Disk full. Free space to resume writes."
	case WriteReady:
		return "Ready"
	case WriteNotReady:
		return "Not ready"
	default:
		return unavailable
	}
}

func browserByteCount(n *uint64) string {
	if n == nil {
		return unavailable
	}
	return strconv.FormatUint(*n, 10)
}
