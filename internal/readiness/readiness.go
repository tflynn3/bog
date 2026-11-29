// Package readiness reports whether a replayed Bog server can accept writes.
package readiness

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

const (
	sampleInterval = time.Second
	maxEvidenceAge = 5 * time.Second
)

type commitState uint8

const (
	durable commitState = iota + 1
	rolledBack
	uncertain
)

type outcome struct {
	state commitState
	at    time.Time
	cause string
}

type sample struct {
	at       time.Time
	headroom bool
	failed   bool
}

type status struct {
	Ready    bool   `json:"ready"`
	Reason   string `json:"reason"`
	Category string `json:"category,omitempty"`
}

type monitor struct {
	mu      sync.Mutex
	sample  sample
	outcome outcome
}

// start runs one probe at a time, starting immediately and pausing between
// probes. A probe's age starts before the call, so delayed results can't be
// mistaken for fresh observations.
func start(ctx context.Context, interval time.Duration, probe func() (bool, error)) *monitor {
	m := &monitor{}
	go func() {
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			if ctx.Err() != nil {
				return
			}
			at := time.Now()
			headroom, err := probe()
			m.mu.Lock()
			if ctx.Err() != nil {
				m.mu.Unlock()
				return
			}
			m.sample = sample{at: at, headroom: headroom, failed: err != nil}
			m.mu.Unlock()
			timer.Reset(interval)
		}
	}()
	return m
}

// observe orders outcomes by completion time and keeps uncertainty sticky.
func (m *monitor) observe(result outcome) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if result.state == 0 || m.outcome.state == uncertain {
		return
	}
	if result.state != uncertain && !result.at.After(m.outcome.at) {
		return
	}
	m.outcome = result
}

func (m *monitor) snapshot(now time.Time, fresh *sample, eventIndexRecovering bool) status {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch m.outcome.state {
	case uncertain:
		return status{Reason: "recovery_required", Category: m.outcome.cause}
	case rolledBack:
		return status{Reason: "wal_rollback", Category: m.outcome.cause}
	}
	if eventIndexRecovering {
		return status{Reason: "event_index_recovering"}
	}
	if fresh != nil {
		return fresh.status(now)
	}
	if m.outcome.state == durable && m.outcome.at.After(m.sample.at) && now.Sub(m.outcome.at) < maxEvidenceAge {
		return status{Ready: true, Reason: "ready"}
	}
	return m.sample.status(now)
}

func (s sample) status(now time.Time) status {
	switch {
	case s.at.IsZero():
		return status{Reason: "sampling_pending"}
	case now.Sub(s.at) >= maxEvidenceAge:
		return status{Reason: "sample_stale"}
	case s.failed:
		return status{Reason: "sample_unavailable"}
	case !s.headroom:
		return status{Reason: "low_disk_headroom"}
	default:
		return status{Ready: true, Reason: "ready"}
	}
}

type readyHandler struct {
	api             http.Handler
	monitor         *monitor
	latest          func() outcome
	eventIndexReady func() bool
}

func (h *readyHandler) eventIndexRecovering() bool {
	return h.eventIndexReady != nil && !h.eventIndexReady()
}

func (h *readyHandler) snapshot(fresh *sample, eventIndexRecovering bool) status {
	if h.latest != nil {
		h.monitor.observe(h.latest())
	}
	return h.monitor.snapshot(time.Now(), fresh, eventIndexRecovering)
}

// ServeHTTP adds an exact, uncached GET /ready route to the API. Its probes
// run in the sampler and never on the request path.
func (h *readyHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/ready" {
		h.api.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	current := h.snapshot(nil, h.eventIndexRecovering())
	w.Header().Set("Content-Type", "application/json")
	if !current.Ready {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	if err := json.NewEncoder(w).Encode(current); err != nil {
		// Abort the stream if the response can no longer be completed.
		panic(http.ErrAbortHandler)
	}
}
