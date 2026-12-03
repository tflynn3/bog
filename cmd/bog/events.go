package main

import (
	"context"
	"errors"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

var (
	_ httpapi.EventSource             = (*retained)(nil)
	_ httpapi.EventSourceAvailability = (*retained)(nil)
	_ httpapi.EventSourceScanBound    = (*retained)(nil)
	_ httpapi.ProjectedEventCapture   = (*eventCapture)(nil)
)

// Event scans hold one candidate per overlapping run and retrieve one row at
// a time. Include heap growth, run closures, per-record WAL JSON decoding,
// retained postings (including short-window locators), raw restart scratch,
// and response encoder scratch.
// Typed field backing is charged alongside the raw line backing.
func eventScanBound(projector *ingest.EventProjector, frames, segments, rowBytes, lineBytes int) uint64 {
	return (1 << 20) + uint64(frames)*768 + uint64(segments)*1152 + uint64(rowBytes)*8 + uint64(lineBytes)*2 +
		projector.ScanScratchBytes()
}

func (s *retained) EventScanBytes(httpapi.EventRequest) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.eventScanBytesLocked()
}

func (s *retained) eventScanBytesLocked() uint64 {
	frames, rowBytes := s.wal.EventScanStats()
	return eventScanBound(s.projector, frames, s.current.EventSegments, rowBytes, s.current.MaxLineBytes) +
		s.catalog.ProjectedScanBytes()
}

func (s *retained) EventAvailability() error {
	if s.policy.ocsfDisabled {
		return httpapi.ErrOCSFDisabled
	}
	if !s.EventIndexReady() {
		return httpapi.ErrEventIndexUnavailable
	}
	return nil
}

func (s *retained) OpenEvents(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork) (httpapi.EventCapture, error) {
	return openRetainedEvents(ctx, req, work, s.EventAvailability, s.pin, s)
}

func openRetainedEvents(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork,
	available func() error, pin func(context.Context) (*retainedView, error), owner *retained,
) (httpapi.EventCapture, error) {
	capture, err := pinEventCapture(ctx, work, available, pin, owner)
	if err != nil {
		return nil, err
	}
	if capture.view.eventScanBytes() > req.ScanBytes {
		return nil, errors.Join(httpapi.ErrQueryScanCapacityExhausted, capture.Close())
	}
	return capture, nil
}

func pinEventCapture(ctx context.Context, work *store.QueryWork, available func() error,
	pin func(context.Context) (*retainedView, error), owner *retained,
) (*eventCapture, error) {
	if err := available(); err != nil {
		return nil, err
	}
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	region := trace.StartRegion(ctx, "events capture")
	view, err := pin(ctx)
	region.End()
	if errors.Is(err, checkpoint.ErrExhausted) {
		return nil, errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
	}
	if err != nil {
		return nil, err
	}
	return &eventCapture{owner: owner, view: view}, nil
}

func (v *retainedView) eventScanBytes() uint64 {
	frames, rowBytes := v.tail.EventScanStats()
	g := v.reader.Generation()
	n := eventScanBound(v.projector, frames, g.EventSegments, rowBytes, g.MaxLineBytes) + v.reader.ProjectedScanBytes()
	if v.original != nil {
		n += v.original.eventScanBytes()
	}
	return n
}

type eventCapture struct {
	owner *retained
	view  *retainedView
}

func (c *eventCapture) Close() error {
	err := c.view.close()
	c.owner.signalMaintenance()
	return err
}

// ScanProjected reduces each member's retained history and committed suffix
// independently. The capture already separates covered rows from the suffix.
func (c *eventCapture) ScanProjected(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
	if visit == nil {
		return errors.New("nil projected event visitor")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.Start.Before(req.End) {
		if c.view.original != nil {
			if err := c.view.original.scanProjected(ctx, req, work, visit); err != nil {
				return err
			}
		}
		if err := c.view.scanProjected(ctx, req, work, visit); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return work.Charge()
}

func (v *retainedView) scanProjected(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
	if err := v.reader.VisitProjectedEvents(ctx, req.Start, req.End, req.Filter, work, visit); err != nil {
		return err
	}
	return v.scanProjectedTail(ctx, req, work, visit)
}

func (v *retainedView) scanProjectedTail(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error) error {
	filter := req.Filter
	if err := chargeEventFilter(work, filter); err != nil {
		return err
	}
	key := filter.TailIndexKey()
	return v.tail.EventCandidateRuns(ctx, req.Start, req.End, key, work, func(run ingest.EventRun) error {
		cursor, err := run.Candidates(ctx, key, req.Start, req.End, work)
		if err != nil {
			return err
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			posting, ok, err := cursor.Next()
			if err != nil || !ok {
				return err
			}
			row, err := run.Load(posting, work)
			if err != nil {
				return err
			}
			event, ok, err := v.projector.ProjectWithWork(row.Line, work)
			if err != nil {
				return err
			}
			if ok && filter.Matches(event) {
				if err := visit(row.TS, event); err != nil {
					return err
				}
			}
		}
	})
}

func chargeEventFilter(work *store.QueryWork, filter ingest.OCSFFilter) error {
	return work.Charge(1, uint64(len(filter.User)+len(filter.Path)+len(filter.SourceIP)+
		len(filter.ActorUID)+len(filter.UserUID)+len(filter.CommandLine)))
}
