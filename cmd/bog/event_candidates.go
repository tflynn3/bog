package main

import (
	"container/heap"
	"context"
	"errors"
	"math/bits"
	"runtime/trace"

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
	key := req.Filter.IndexKey()
	filter := req.Filter
	selectiveText := filter.ClassUID == ingest.Authentication && filter.User != "" ||
		filter.ClassUID == ingest.HTTPActivity && filter.Path != ""
	scratch := history.AcquireEventCandidateScratch()
	defer scratch.Release()
	var runs eventHeap
	addView := func(view *retainedView, offset uint64) error {
		defer trace.StartRegion(ctx, "events candidate planning").End()
		add := func(run ingest.EventRun) error {
			cursor, err := run.Candidates(ctx, key, req.Start, req.End, work)
			if err != nil {
				return err
			}
			p, ok, err := cursor.Next()
			if ok {
				runs = append(runs, eventCandidate{cursor, p, offset, view.projector})
			}
			return err
		}
		if err := view.tail.EventCandidateRuns(ctx, req.Start, req.End, key, work, add); err != nil {
			return err
		}
		if selectiveText && filter.SourceIP == "" {
			return view.reader.EventQueryRuns(ctx, req.Start, req.End, key, work, scratch, add)
		}
		return view.reader.EventCandidateRuns(ctx, req.Start, req.End, work, scratch, add)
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
		row, match, err := first.match(ctx, req.Filter, work)
		if err != nil {
			return err
		}
		if match {
			if err := visit(row); err != nil {
				return err
			}
			n++
			if req.Limit > 0 && n == req.Limit {
				return ctx.Err()
			}
		}
		p, ok, err := first.cursor.Next()
		if err != nil {
			return err
		}
		if err := work.Charge(1 + 2*uint64(bits.Len(uint(len(runs))))); err != nil {
			return err
		}
		if ok {
			first.posting = p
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

type eventCandidate struct {
	cursor    ingest.EventCursor
	posting   ingest.Posting
	offset    uint64
	projector *ingest.EventProjector
}

func (c *eventCandidate) match(ctx context.Context, filter ingest.OCSFFilter, work *store.QueryWork) (httpapi.EventRow, bool, error) {
	run := c.cursor.Run
	if run.Project != nil {
		event, err := run.Project(c.posting, work)
		if err != nil || !filter.Matches(event) {
			return httpapi.EventRow{}, false, err
		}
		row, err := c.rawLine(ctx, work)
		return httpapi.EventRow{Raw: row, Event: event}, err == nil, err
	}
	row, err := c.rawLine(ctx, work)
	if err != nil {
		return httpapi.EventRow{}, false, err
	}
	event, ok, err := c.projector.ProjectWithWork(row.Line, work)
	return httpapi.EventRow{Raw: row, Event: event}, ok && filter.Matches(event), err
}

func (c *eventCandidate) rawLine(ctx context.Context, work *store.QueryWork) (store.Row, error) {
	defer trace.StartRegion(ctx, "events raw line").End()
	return c.cursor.Run.Load(c.posting, work)
}

type eventHeap []eventCandidate

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	a, b := h[i].posting, h[j].posting
	a.Ordinal += h[i].offset
	b.Ordinal += h[j].offset
	return ingest.ComparePostings(a, b) < 0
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
