package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"sync"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/patterns"
	"bog/internal/store"
)

func (s *retained) archiveOffloadHandler(lifetime context.Context, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q, parseErr := url.ParseQuery(r.URL.RawQuery)
	before, err := time.Parse(time.RFC3339Nano, q.Get("before"))
	if parseErr != nil || err != nil || len(q) != 1 || len(q["before"]) != 1 {
		http.Error(w, "invalid archive cutoff", http.StatusBadRequest)
		return
	}
	if !s.archiveOffload.TryLock() {
		http.Error(w, "archive offload in progress", http.StatusServiceUnavailable)
		return
	}
	defer s.archiveOffload.Unlock()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(lifetime, cancel)
	defer stop()
	receipt, err := s.offloadArchive(ctx, before)
	if err != nil {
		log.Printf("offload sealed runs: %v", err)
		switch {
		case errors.Is(err, store.ErrArchiveUnavailable):
			http.Error(w, store.ErrArchiveUnavailable.Error(), http.StatusServiceUnavailable)
		case errors.Is(err, checkpoint.ErrExhausted):
			http.Error(w, "archive offload capacity exhausted", http.StatusServiceUnavailable)
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			http.Error(w, "request cancelled", http.StatusRequestTimeout)
		default:
			http.Error(w, "archive offload failed", http.StatusInternalServerError)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(receipt); err != nil {
		log.Printf("write archive offload receipt: %v", err)
	}
}

func (s *retained) offloadArchive(ctx context.Context, before time.Time) (history.ArchiveReceipt, error) {
	offload, err := s.catalog.PrepareOffload(ctx, before)
	if err != nil {
		return history.ArchiveReceipt{}, err
	}
	return s.publishArchiveOffload(ctx, offload.Publish)
}

func (s *retained) publishArchiveOffload(ctx context.Context,
	publish func(context.Context) (history.ArchiveReceipt, history.Generation, error),
) (history.ArchiveReceipt, error) {
	s.maintenance.Lock()
	defer s.maintenance.Unlock()
	receipt, g, err := publish(ctx)
	if g.Drained == nil {
		return receipt, err
	}
	s.mu.Lock()
	s.current = g
	s.mu.Unlock()
	s.signalMaintenance()
	// Publish returns the generation only after durable selection. Cleanup
	// failures after that point cannot change the installed row receipt.
	if err != nil {
		log.Printf("clean up installed archive placement: %v", err)
	}
	return receipt, nil
}

// Archive-enabled requests read the captured run source instead of using
// cross-request raw result caching. The event adapter uses the same captured
// source for projected originals.
type archiveSearchSource struct{ *retained }

func (s archiveSearchSource) Page(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	req.Snapshot = true
	return s.retained.Page(ctx, req, work)
}

func (s archiveSearchSource) OpenEvents(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork) (httpapi.EventCapture, error) {
	capture, err := s.retained.OpenEvents(ctx, req, work)
	if err != nil {
		return nil, err
	}
	return archiveEventCapture{capture.(*eventCapture)}, nil
}

func (s archiveSearchSource) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork,
	reserve func(uint64) error,
) (httpapi.EventCapture, error) {
	capture, err := s.retained.OpenEventsWithScanReservation(ctx, req, work, reserve)
	if err != nil {
		return nil, err
	}
	return archiveEventCapture{capture.(*eventCapture)}, nil
}

type archiveEventCapture struct{ *eventCapture }

func (c archiveEventCapture) Scan(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	if !bulkEventClassOnly(req) || !c.view.reader.RemoteOverlap(req.Start, req.End) {
		return c.eventCapture.Scan(ctx, req, work, visit)
	}
	if err := chargeEventFilter(work, req.Filter); err != nil {
		return err
	}
	scratch := history.AcquireEventCandidateScratch()
	defer scratch.Release()
	var matches eventMatches
	defer func() { releaseEventMatches(matches.items) }()
	if err := c.view.eventCursors(ctx, req, work, scratch, func(cursor ingest.EventCursor, v *retainedView) error {
		return matches.collect(ctx, req, work, cursor, v)
	}); err != nil {
		return err
	}
	return matches.items.deliver(ctx, req.Filter, work, visit)
}

func (c archiveEventCapture) ScanProjected(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
	if err := c.eventCapture.ScanProjected(ctx, req, work, visit); err != nil {
		return err
	}
	if !c.view.reader.RemoteOverlap(req.Start, req.End) {
		return nil
	}
	return c.view.reader.VisitRemoteProjectedEvents(ctx, req.Start, req.End, req.Filter, c.view.projector, work, visit)
}

type archivePatternRuntime struct {
	*patternRuntime
	requested chan struct{}
	activate  sync.Once
}

func newArchivePatternRuntime(ctx context.Context, source servingSearchSource) *archivePatternRuntime {
	p := &archivePatternRuntime{patternRuntime: &patternRuntime{servingSearchSource: source}, requested: make(chan struct{})}
	var scratch history.WatchScanScratch
	p.learner = patterns.Start(ctx, func(ctx context.Context, work *store.QueryWork) (patterns.CommittedRows, error) {
		// Background learning must not download archived history on startup.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.requested:
		}
		return p.openPatternRows(ctx, work, &scratch)
	}, nil)
	return p
}

func (p *archivePatternRuntime) PatternModel() *patterns.Model {
	p.activate.Do(func() { close(p.requested) })
	return p.patternRuntime.PatternModel()
}
