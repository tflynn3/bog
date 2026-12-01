package main

import (
	"container/heap"
	"context"
	"errors"
	"math/bits"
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
// retained restart storage, and response encoder scratch. Encoded output has
// its own HTTP reservation.
func eventScanBound(projector *ingest.EventProjector, frames, segments, rowBytes, lineBytes int) uint64 {
	return (1 << 20) + uint64(frames+segments)*768 + uint64(rowBytes)*8 + uint64(lineBytes)*2 +
		projector.ScanScratchBytes()
}

func (s *retained) EventScanBytes(httpapi.EventRequest) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.eventScanBytesLocked()
}

func (s *retained) eventScanBytesLocked() uint64 {
	frames, rowBytes := s.wal.EventScanStats()
	return max(eventScanBound(s.projector, frames, s.current.EventSegments, rowBytes, s.current.MaxLineBytes),
		s.catalog.ProjectedScanBytes())
}

func (s *retained) EventAvailability() error {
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
	if err := available(); err != nil {
		return nil, err
	}
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	view, err := pin(ctx)
	if errors.Is(err, checkpoint.ErrExhausted) {
		return nil, errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
	}
	if err != nil {
		return nil, err
	}
	capture := &eventCapture{owner: owner, view: view}
	if view.eventScanBytes() > req.ScanBytes {
		return nil, errors.Join(httpapi.ErrQueryScanCapacityExhausted, capture.Close())
	}
	return capture, nil
}

func (v *retainedView) eventScanBytes() uint64 {
	frames, rowBytes := v.tail.EventScanStats()
	g := v.reader.Generation()
	// The ordered scan bound also covers WAL projection. The typed scan
	// uses sidecar and WAL scratch in separate phases.
	n := max(eventScanBound(v.projector, frames, g.EventSegments, rowBytes, g.MaxLineBytes), v.reader.ProjectedScanBytes())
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
	key := filter.IndexKey()
	return v.tail.EventRuns(req.Start, req.End, work, func(run ingest.EventRun) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		i, err := run.Seek(key, req.Start, work)
		if err != nil {
			return err
		}
		for cursor := (eventCursor{run: run, i: i}); ; cursor.i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			ok, err := cursor.read(key, req.End, work)
			if err != nil || !ok {
				return err
			}
			row, err := run.Load(cursor.posting, work)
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

func (c *eventCapture) Scan(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	filter := req.Filter
	if err := chargeEventFilter(work, filter); err != nil {
		return err
	}
	if !req.Start.Before(req.End) {
		return nil
	}
	key := filter.IndexKey()
	end := req.End
	var runs eventHeap
	addView := func(view *retainedView, offset uint64) error {
		add := func(run ingest.EventRun) error {
			i, err := run.Seek(key, req.Start, work)
			if err != nil {
				return err
			}
			cursor := eventCursor{run: run, i: i, offset: offset}
			ok, err := cursor.read(key, end, work)
			if ok {
				runs = append(runs, cursor)
			}
			return err
		}
		if err := view.tail.EventRuns(req.Start, end, work, add); err != nil {
			return err
		}
		return view.reader.EventRuns(ctx, req.Start, end, work, add)
	}
	if original := c.view.original; original != nil {
		if err := addView(original, 0); err != nil {
			return err
		}
	}
	if err := addView(c.view, c.view.offset); err != nil {
		return err
	}
	if err := work.Charge(2 * uint64(len(runs))); err != nil {
		return err
	}
	heap.Init(&runs)
	for n := 0; len(runs) != 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		first := &runs[0]
		row, err := first.run.Load(first.posting, work)
		if err != nil {
			return err
		}
		event, ok, err := c.view.projector.ProjectWithWork(row.Line, work)
		if err != nil {
			return err
		}
		if ok && filter.Matches(event) {
			if err := visit(httpapi.EventRow{Raw: row, Event: event}); err != nil {
				return err
			}
			n++
			if req.Limit > 0 && n == req.Limit {
				return nil
			}
		}
		first.i++
		ok, err = first.read(key, end, work)
		if err != nil {
			return err
		}
		if err := work.Charge(1 + 2*uint64(bits.Len(uint(len(runs))))); err != nil {
			return err
		}
		if ok {
			heap.Fix(&runs, 0)
		} else {
			heap.Pop(&runs)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return work.Charge()
}

type eventCursor struct {
	run     ingest.EventRun
	i       int
	posting ingest.Posting
	offset  uint64
}

func (c *eventCursor) read(key uint64, end time.Time, work *store.QueryWork) (bool, error) {
	if c.i == c.run.Count {
		return false, nil
	}
	p, err := c.run.Read(c.i, work)
	if err != nil {
		return false, err
	}
	c.posting = p
	return p.Key == key && p.Time().Before(end), nil
}

type eventHeap []eventCursor

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	a, b := h[i].posting, h[j].posting
	a.Ordinal += h[i].offset
	b.Ordinal += h[j].offset
	return ingest.ComparePostings(a, b) < 0
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(eventCursor)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	cursor := (*h)[last]
	(*h)[last] = eventCursor{}
	*h = (*h)[:last]
	return cursor
}
