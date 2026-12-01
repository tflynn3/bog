//go:build linux

package main

import (
	"sync"

	"bog/internal/httpapi"
)

// projectAdmissionGate counts admitted operations, including on projects with no cap.
// Its limit is fixed at startup. The mutex keeps the counts and snapshots
// consistent across HTTP requests and follower workers.
type projectAdmissionGate struct {
	limit int

	mu       sync.Mutex
	inFlight int
	refused  uint64
}

type projectWriteGate = projectAdmissionGate

func newProjectGates(cfg projectConfig) (writes, searches map[string]*projectAdmissionGate) {
	writes = make(map[string]*projectAdmissionGate, len(cfg.ids))
	searches = make(map[string]*projectAdmissionGate, len(cfg.ids))
	for _, id := range cfg.ids {
		options := cfg.options[id]
		writes[id] = &projectAdmissionGate{limit: int(options.WriteConcurrency)}
		searches[id] = &projectAdmissionGate{limit: int(options.SearchConcurrency)}
	}
	return writes, searches
}

func (g *projectAdmissionGate) TryAcquire() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.limit != 0 && g.inFlight >= g.limit {
		g.refused++
		return false
	}
	g.inFlight++
	return true
}

func (g *projectAdmissionGate) Release() {
	g.mu.Lock()
	g.inFlight--
	g.mu.Unlock()
}

func (g *projectAdmissionGate) snapshot() httpapi.ProjectAdmissionStatus {
	g.mu.Lock()
	defer g.mu.Unlock()
	status := httpapi.ProjectAdmissionStatus{InFlight: g.inFlight, Refused: g.refused}
	if g.limit != 0 {
		status.Limit = new(g.limit)
		status.AtLimit = g.inFlight >= g.limit
	}
	return status
}
