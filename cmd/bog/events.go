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
)

// Event scans hold one candidate per overlapping run and retrieve one row at
// a time. Include heap growth, run closures, per-record WAL JSON decoding,
// retained restart storage, and response encoder scratch. Encoded output has
// its own HTTP reservation.
func (s *retained) eventScanBound(frames, segments, rowBytes, lineBytes int) uint64 {
	return (1 << 20) + uint64(frames+segments)*768 + uint64(rowBytes)*8 + uint64(lineBytes)*2 +
		s.projector.ScanScratchBytes()
}

func (s *retained) EventScanBytes(req httpapi.EventRequest) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames, rowBytes := s.wal.EventScanStats()
	return s.eventScanBound(frames, s.current.EventSegments, rowBytes, s.current.MaxLineBytes)
}

func (s *retained) EventAvailability() error {
	if !s.EventIndexReady() {
		return httpapi.ErrEventIndexUnavailable
	}
	return nil
}

func (s *retained) OpenEvents(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork) (httpapi.EventCapture, error) {
	if err := s.EventAvailability(); err != nil {
		return nil, err
	}
	if err := work.Charge(1); err != nil {
		return nil, err
	}
	s.mu.Lock()
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	if errors.Is(err, checkpoint.ErrExhausted) {
		return nil, errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
	}
	if err != nil {
		return nil, err
	}
	frames, rowBytes := view.tail.EventScanStats()
	g := view.reader.Generation()
	capture := &eventCapture{owner: s, view: view}
	if s.eventScanBound(frames, g.EventSegments, rowBytes, g.MaxLineBytes) > req.ScanBytes {
		return nil, errors.Join(httpapi.ErrQueryScanCapacityExhausted, capture.Close())
	}
	return capture, nil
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

func (c *eventCapture) Scan(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	filter := req.Filter
	if err := work.Charge(1, uint64(len(filter.User)+len(filter.Path)+len(filter.SourceIP)+
		len(filter.ActorUID)+len(filter.UserUID)+len(filter.CommandLine))); err != nil {
		return err
	}
	if !req.Start.Before(req.End) {
		return nil
	}
	key := filter.IndexKey()
	end := req.End
	view := c.view
	var runs eventHeap
	add := func(run ingest.EventRun) error {
		i, err := run.Seek(key, req.Start, work)
		if err != nil {
			return err
		}
		cursor := eventCursor{run: run, i: i}
		ok, err := cursor.read(key, end, work)
		if ok {
			runs = append(runs, cursor)
		}
		return err
	}
	if err := view.tail.EventRuns(req.Start, end, work, add); err != nil {
		return err
	}
	if err := view.reader.EventRuns(ctx, req.Start, end, work, add); err != nil {
		return err
	}
	if err := work.Charge(2 * uint64(len(runs))); err != nil {
		return err
	}
	heap.Init(&runs)
	for n := 0; len(runs) != 0; {
		first := &runs[0]
		row, err := first.run.Load(first.posting, work)
		if err != nil {
			return err
		}
		event, ok, err := c.owner.projector.ProjectWithWork(row.Line, work)
		if err != nil {
			return err
		}
		if ok && filter.Matches(event) {
			if err := visit(httpapi.EventRow{Raw: row, Event: event}); err != nil {
				return err
			}
			n++
			if n == req.Limit {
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
	return work.Charge()
}

type eventCursor struct {
	run     ingest.EventRun
	i       int
	posting ingest.Posting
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

func (h eventHeap) Len() int           { return len(h) }
func (h eventHeap) Less(i, j int) bool { return ingest.ComparePostings(h[i].posting, h[j].posting) < 0 }
func (h eventHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)        { *h = append(*h, x.(eventCursor)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	cursor := (*h)[last]
	(*h)[last] = eventCursor{}
	*h = (*h)[:last]
	return cursor
}
