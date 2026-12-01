//go:build linux

package main

import (
	"sync"

	"bog/internal/httpapi"
)

// projectWriteGate counts admitted writes, including on projects with no cap.
// Its limit is fixed at startup. The mutex keeps the counts and snapshots
// consistent across HTTP requests and follower workers.
type projectWriteGate struct {
	limit int

	mu       sync.Mutex
	inFlight int
	refused  uint64
}

func newProjectWriteGates(cfg projectConfig) map[string]*projectWriteGate {
	gates := make(map[string]*projectWriteGate, len(cfg.ids))
	for _, id := range cfg.ids {
		gates[id] = &projectWriteGate{limit: int(cfg.options[id].WriteConcurrency)}
	}
	return gates
}

func (g *projectWriteGate) TryAcquire() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.limit != 0 && g.inFlight >= g.limit {
		g.refused++
		return false
	}
	g.inFlight++
	return true
}

func (g *projectWriteGate) Release() {
	g.mu.Lock()
	g.inFlight--
	g.mu.Unlock()
}

func (g *projectWriteGate) snapshot() httpapi.ProjectWriteStatus {
	g.mu.Lock()
	defer g.mu.Unlock()
	status := httpapi.ProjectWriteStatus{InFlight: g.inFlight, Refused: g.refused}
	if g.limit != 0 {
		status.Limit = new(g.limit)
		status.AtLimit = g.inFlight >= g.limit
	}
	return status
}
