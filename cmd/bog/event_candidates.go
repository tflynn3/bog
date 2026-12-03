package main

import (
	"container/heap"
	"context"
	"errors"
	"math/bits"
	"runtime/trace"
	"slices"

	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

func (c *eventCapture) Scan(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if visit == nil {
		return errors.New("nil event visitor")
	}
	if err := chargeEventFilter(work, req.Filter); err != nil {
		return err
	}
	if !req.Start.Before(req.End) {
		return nil
	}
	scratch := history.AcquireEventCandidateScratch()
	defer scratch.Release()
	scanRuns := func(visit func(ingest.EventCursor, *retainedView) error) error {
		if original := c.view.original; original != nil {
			if err := original.eventCursors(ctx, req, work, scratch, visit); err != nil {
				return err
			}
		}
		return c.view.eventCursors(ctx, req, work, scratch, visit)
	}
	if req.Limit > 0 {
		matches := make(eventMatches, 0, req.Limit)
		if err := scanRuns(func(cursor ingest.EventCursor, view *retainedView) error {
			return matches.collect(ctx, req, work, cursor, view)
		}); err != nil {
			return err
		}
		return matches.deliver(ctx, req.Filter, work, visit)
	}

	var runs eventHeap
	if err := scanRuns(func(cursor ingest.EventCursor, view *retainedView) error {
		p, ok, err := cursor.Next()
		if ok {
			runs = append(runs, eventCandidate{cursor, p, view.offset, view.projector})
		}
		return err
	}); err != nil {
		return err
	}
	return runs.deliver(ctx, req, work, visit)
}

func (v *retainedView) eventCursors(ctx context.Context, req httpapi.EventRequest,
	work *store.QueryWork, scratch *history.EventCandidateScratch, visit func(ingest.EventCursor, *retainedView) error,
) error {
	defer trace.StartRegion(ctx, "events candidate planning").End()
	scan := func(indexKey uint64, run ingest.EventRun) error {
		cursor, err := run.Candidates(ctx, indexKey, req.Start, req.End, work)
		if err != nil {
			return err
		}
		return visit(cursor, v)
	}
	region := trace.StartRegion(ctx, "events WAL planning")
	tailKey := req.Filter.TailIndexKey()
	err := v.tail.EventCandidateRuns(ctx, req.Start, req.End, tailKey, work, func(run ingest.EventRun) error {
		return scan(tailKey, run)
	})
	region.End()
	if err != nil {
		return err
	}
	defer trace.StartRegion(ctx, "events retained planning").End()
	filter := req.Filter
	key := filter.IndexKey()
	add := func(run ingest.EventRun) error { return scan(key, run) }
	selectiveText := filter.ClassUID == ingest.Authentication && filter.User != "" ||
		filter.ClassUID == ingest.HTTPActivity && filter.Path != ""
	if selectiveText && filter.SourceIP == "" {
		return v.reader.EventQueryRuns(ctx, req.Start, req.End, key, filter.EventFilter, work, scratch, add)
	}
	return v.reader.EventCandidateRuns(ctx, req.Start, req.End, work, scratch, add)
}

// eventMatch retains just the posting and the operations needed to resolve
// it again within the capture. In particular, it does not keep a seek
// cursor or the list of postings from the short-window optimization.
type eventMatch struct {
	posting   ingest.Posting
	offset    uint64
	load      func(ingest.Posting, *store.QueryWork) (store.Row, error)
	project   func(ingest.Posting, *store.QueryWork) (ingest.OCSFEvent, error)
	projector *ingest.EventProjector
}

func compareEventMatches(a, b eventMatch) int {
	return compareEventPositions(a.posting, a.offset, b.posting, b.offset)
}

func compareEventPositions(a ingest.Posting, aOffset uint64, b ingest.Posting, bOffset uint64) int {
	a.Ordinal += aOffset
	b.Ordinal += bOffset
	return ingest.ComparePostings(a, b)
}

// The root is the latest selected match. Every posting run is chronological
// for its chosen key, so nothing after a posting that loses to the root can
// enter the result. This holds for overlapping runs and backdated appends.
type eventMatches []eventMatch

func (h eventMatches) Len() int           { return len(h) }
func (h eventMatches) Less(i, j int) bool { return compareEventMatches(h[i], h[j]) > 0 }
func (h eventMatches) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *eventMatches) Push(v any)        { *h = append(*h, v.(eventMatch)) }
func (h *eventMatches) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = eventMatch{}
	*h = (*h)[:last]
	return v
}

func (h *eventMatches) collect(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, cursor ingest.EventCursor, view *retainedView) error {
	for {
		p, ok, err := cursor.Next()
		if err != nil || !ok {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		if len(*h) == req.Limit && compareEventPositions(p, view.offset, (*h)[0].posting, (*h)[0].offset) >= 0 {
			return nil
		}
		match := eventMatch{p, view.offset, cursor.Run.Load, cursor.Run.Project, view.projector}
		_, event, projected, err := match.value(ctx, work)
		if err != nil {
			return err
		}
		if !projected || !req.Filter.Matches(event) {
			continue
		}
		if err := work.Charge(2 * uint64(bits.Len(uint(len(*h)+1)))); err != nil {
			return err
		}
		if len(*h) < req.Limit {
			heap.Push(h, match)
		} else {
			(*h)[0] = match
			heap.Fix(h, 0)
		}
	}
}

func (h eventMatches) deliver(ctx context.Context, filter ingest.OCSFFilter, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	if err := work.Charge(uint64(len(h)) * (1 + 4*uint64(bits.Len(uint(len(h)))))); err != nil {
		return err
	}
	slices.SortFunc(h, compareEventMatches)
	for _, match := range h {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, ok, err := match.row(ctx, filter, work)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("pinned event match changed")
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (runs eventHeap) deliver(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	if err := work.Charge(2 * uint64(len(runs))); err != nil {
		return err
	}
	if len(runs) > 1 {
		heap.Init(&runs)
	}
	for len(runs) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		first := &runs[0]
		run := first.cursor.Run
		locator := eventMatch{first.posting, first.offset, run.Load, run.Project, first.projector}
		row, match, err := locator.row(ctx, req.Filter, work)
		if err != nil {
			return err
		}
		if match {
			if err := visit(row); err != nil {
				return err
			}
		}
		p, ok, err := first.cursor.Next()
		if err != nil {
			return err
		}
		if err := work.Charge(1 + 2*uint64(bits.Len(uint(len(runs))))); err != nil {
			return err
		}
		if !ok {
			if len(runs) == 1 {
				break
			}
			heap.Pop(&runs)
			continue
		}
		first.posting = p
		if len(runs) > 1 {
			heap.Fix(&runs, 0)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return work.Charge()
}

type eventCandidate struct {
	cursor    ingest.EventCursor
	posting   ingest.Posting
	offset    uint64
	projector *ingest.EventProjector
}

func (m eventMatch) row(ctx context.Context, filter ingest.OCSFFilter, work *store.QueryWork) (httpapi.EventRow, bool, error) {
	row, event, ok, err := m.value(ctx, work)
	if err != nil || !ok || !filter.Matches(event) {
		return httpapi.EventRow{}, false, err
	}
	if m.project != nil {
		row, err = m.rawLine(ctx, work)
	}
	return httpapi.EventRow{Raw: row, Event: event}, err == nil, err
}

func (m eventMatch) value(ctx context.Context, work *store.QueryWork) (store.Row, ingest.OCSFEvent, bool, error) {
	if m.project != nil {
		event, err := m.project(m.posting, work)
		return store.Row{}, event, err == nil, err
	}
	row, err := m.rawLine(ctx, work)
	if err != nil {
		return store.Row{}, ingest.OCSFEvent{}, false, err
	}
	event, ok, err := m.projector.ProjectWithWork(row.Line, work)
	return row, event, ok, err
}

func (m eventMatch) rawLine(ctx context.Context, work *store.QueryWork) (store.Row, error) {
	defer trace.StartRegion(ctx, "events raw line").End()
	return m.load(m.posting, work)
}

type eventHeap []eventCandidate

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	return compareEventPositions(h[i].posting, h[i].offset, h[j].posting, h[j].offset) < 0
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(eventCandidate)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	cursor := (*h)[last]
	(*h)[last] = eventCandidate{}
	*h = (*h)[:last]
	return cursor
}
