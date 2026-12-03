package main

import (
	"context"
	"errors"
	"math"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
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

// eventTailScratch includes one encoded WAL row, its JSON decoder and
// projected values, and any local regexp evaluation. An exhaustive ordered
// scan also retains posting cursors. A limited scan visits frames serially.
func eventTailScratch(projector *ingest.EventProjector, frames, rowBytes, limit int) uint64 {
	n := uint64(rowBytes)*8 + projector.ScanScratchBytes()
	if limit <= 0 {
		n += uint64(frames) * 768
	}
	return n
}

const (
	eventMatchBytes     = 768
	eventMatchTextBytes = 256
)

func eventScanBytes(req httpapi.EventRequest, scratch uint64) uint64 {
	// Includes one active run and the response encoder's chunk scratch.
	// Encoded response records have their own independent admission.
	n := (256 << 10) + scratch
	if req.Limit > 0 {
		n += history.EventRangeReadBytes
		// The locator and inline EventRow use 256 bytes on 64-bit
		// targets. The raw and projection closures fit in 128 bytes,
		// leaving room for the short text allocation and heap rounding.
		// Serial scratch covers the decoded candidate. Its short copy
		// is made after clearing the displaced slot.
		if uint64(req.Limit) > (math.MaxUint64-n)/eventMatchBytes {
			return math.MaxUint64
		}
		n += uint64(req.Limit) * eventMatchBytes
	}
	return n
}

func (s *retained) EventScanBytes(req httpapi.EventRequest) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return eventScanBytes(req, s.eventScanScratchLocked(req))
}

func (s *retained) eventScanScratchLocked(req httpapi.EventRequest) uint64 {
	frames, rowBytes := s.wal.EventScanStats()
	return eventTailScratch(s.projector, frames, rowBytes, req.Limit) +
		s.catalog.EventCandidateScanBytes(req.Start, req.End, req.Limit <= 0)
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
	if bound := eventScanBytes(req, capture.view.eventScanScratch(req)); bound == math.MaxUint64 || bound > req.ScanBytes {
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

func (v *retainedView) eventScanScratch(req httpapi.EventRequest) uint64 {
	frames, rowBytes := v.tail.EventScanStats()
	n := eventTailScratch(v.projector, frames, rowBytes, req.Limit) +
		v.reader.EventCandidateScanBytes(req.Start, req.End, req.Limit <= 0)
	if v.original != nil {
		n += v.original.eventScanScratch(req)
	}
	return n
}

type eventCapture struct {
	owner *retained
	view  *retainedView
}

func (c *eventCapture) Close() error {
	return c.view.closeOneShot(c.owner)
}

func (v *retainedView) closeOneShot(owner *retained) error {
	err := v.close()
	// Release both members before either maintenance worker can reclaim.
	owner.signalPinRelease()
	if original := v.original; original != nil {
		original.s.signalPinRelease()
	}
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
