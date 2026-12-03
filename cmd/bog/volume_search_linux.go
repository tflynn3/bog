//go:build linux

package main

import (
	"context"
	"errors"
	"time"

	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

var (
	_ httpapi.PageSource              = (*volumeSource)(nil)
	_ httpapi.PageSourceScanBound     = (*volumeSource)(nil)
	_ httpapi.EventSource             = (*volumeSource)(nil)
	_ httpapi.EventSourceAvailability = (*volumeSource)(nil)
	_ httpapi.EventSourceScanBound    = (*volumeSource)(nil)
	_ httpapi.TimelineWatchSource     = (*volumeSource)(nil)
)

type volumeSource struct {
	original, active *retained
	cutoff           uint64
}

// The active owner's mutex pairs the current B manifest with its tail.
// A's cutoff is immutable, so its capture also belongs to this snapshot.
func (s *volumeSource) pinLocked(ctx context.Context) (*retainedView, error) {
	a, err := s.original.pin(ctx)
	if err != nil {
		return nil, err
	}
	b, err := s.active.pinLocked(ctx)
	if err != nil {
		return nil, errors.Join(err, a.close())
	}
	b.original, b.offset = a, s.cutoff
	if b.point.CommittedOrdinal > ^uint64(0)-s.cutoff {
		return nil, errors.Join(errors.New("combined append ordinal overflow"), b.close())
	}
	return b, nil
}

func (s *retained) pin(ctx context.Context) (*retainedView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pinLocked(ctx)
}

func (s *volumeSource) Page(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	return s.active.pageWithPin(ctx, req, work, s.pinLocked)
}

func (s *volumeSource) Release(id string) error { return s.active.Release(id) }

func (s *volumeSource) PageScanBytes(req httpapi.PageRequest) uint64 {
	if req.Capture != "" || req.Limit < 1 || req.Limit > 1000 {
		return s.active.PageScanBytes(req)
	}
	return pairedPageScanBytes(req.Limit, s.original.PageScanBytes(req), s.active.PageScanBytes(req))
}

func pairedPageScanBytes(limit int, a, b uint64) uint64 {
	// Only one member scans at a time. One finished page and a merged
	// slice of row references can coexist with the other member's scratch.
	return max(a, b) + pageLineBytes + uint64(limit)*256
}

// Convert a global boundary to B's local ordinal space. If the boundary
// belongs to A, every B row at that timestamp sorts after it.
func additionalPosition(p history.Position, offset uint64) history.Position {
	if p.Ordinal < offset {
		return history.Position{Time: p.Time.Add(-time.Nanosecond), Ordinal: ^uint64(0)}
	}
	p.Ordinal -= offset
	return p
}

func (v *retainedView) mergedPage(ctx context.Context, req httpapi.PageRequest, after *history.Position, work *store.QueryWork) (httpapi.PageResult, error) {
	req.LastPositionOnly = false // The merge can stop at any member row.
	a, err := v.original.localPage(ctx, req, after, work)
	if err != nil {
		return httpapi.PageResult{}, err
	}
	var localAfter *history.Position
	if after != nil {
		p := additionalPosition(*after, v.offset)
		localAfter = &p
	}
	b, err := v.localPage(ctx, req, localAfter, work)
	if err != nil {
		return httpapi.PageResult{}, err
	}

	result := httpapi.PageResult{Rows: make([]httpapi.PageRow, 0, req.Limit)}
	bytes := 0
	for len(a.Rows) != 0 || len(b.Rows) != 0 {
		// A member with More has only returned a prefix. Once that prefix
		// runs out, its next row could precede any unmerged row.
		if len(a.Rows) == 0 && a.More || len(b.Rows) == 0 && b.More {
			break
		}
		if err := work.Charge(1); err != nil {
			return httpapi.PageResult{}, err
		}
		fromA := len(b.Rows) == 0 || len(a.Rows) != 0 && !a.Rows[0].Row.TS.After(b.Rows[0].Row.TS)
		rows := &b.Rows
		if fromA {
			rows = &a.Rows
		}
		row := (*rows)[0]
		if len(result.Rows) == req.Limit || len(result.Rows) > 0 && len(row.Row.Line) > pageLineBytes-bytes {
			break
		}
		if !fromA {
			p, err := parsePagePosition(row.Position)
			if err != nil {
				return httpapi.PageResult{}, err
			}
			row.Position = pagePosition(p.Time, v.offset+p.Ordinal)
		}
		*rows = (*rows)[1:]
		result.Rows = append(result.Rows, row)
		bytes += len(row.Row.Line)
	}
	result.More = a.More || b.More || len(a.Rows) != 0 || len(b.Rows) != 0
	return result, nil
}

func (s *volumeSource) pin(ctx context.Context) (*retainedView, error) {
	s.active.mu.Lock()
	defer s.active.mu.Unlock()
	return s.pinLocked(ctx)
}

func (s *volumeSource) EventAvailability() error {
	if err := s.original.EventAvailability(); err != nil {
		return err
	}
	return s.active.EventAvailability()
}

func (s *volumeSource) EventScanBytes(req httpapi.EventRequest) uint64 {
	// Match the lock order used to capture and update the paired mapping,
	// so both bounds observe the same mapping revision.
	s.active.mu.Lock()
	defer s.active.mu.Unlock()
	s.original.mu.Lock()
	defer s.original.mu.Unlock()
	return eventScanBytes(req, s.original.eventScanScratchLocked(req)+s.active.eventScanScratchLocked(req))
}

func (s *volumeSource) OpenEvents(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork) (httpapi.EventCapture, error) {
	return openRetainedEvents(ctx, req, work, s.EventAvailability, s.pin, s.active)
}

func (s *volumeSource) OpenTimelineWatch(ctx context.Context, work *store.QueryWork) (httpapi.TimelineWatchCapture, error) {
	return openRetainedWatch(ctx, work, s.pin, s.active)
}
