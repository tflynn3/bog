package main

import (
	"container/heap"
	"context"
	"errors"
	"math/bits"
	"runtime/trace"
	"sort"
	"strings"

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
	var scratch *history.EventCandidateScratch
	if c.view.point.NextOrdinal != 0 || c.view.original != nil && c.view.original.point.NextOrdinal != 0 {
		scratch = history.AcquireEventCandidateScratch()
		defer scratch.Release()
	}
	scanRuns := func(visit func(ingest.EventCursor, *retainedView) error) error {
		if original := c.view.original; original != nil {
			if err := original.eventCursors(ctx, req, work, scratch, visit); err != nil {
				return err
			}
		}
		return c.view.eventCursors(ctx, req, work, scratch, visit)
	}
	if req.Limit > 0 {
		var matches eventMatches
		defer func() { releaseEventMatches(matches.items) }()
		collect := func(cursor ingest.EventCursor, view *retainedView) error {
			return matches.collect(ctx, req, work, cursor, view)
		}
		if scratch != nil && c.view.original == nil && bulkEventClassOnly(req) {
			if err := c.view.tailEventCursors(ctx, req, work, collect); err != nil {
				return err
			}
			if len(matches.items) == 0 {
				region := trace.StartRegion(ctx, "events retained class window")
				handled, err := c.view.reader.ScanProjectedClassWindow(ctx, req.Start, req.End, req.Filter.ClassUID,
					req.Limit, work, scratch, func(raw store.Row, event ingest.OCSFEvent) error {
						return visit(httpapi.EventRow{Raw: raw, Event: event})
					})
				region.End()
				if handled || err != nil {
					return err
				}
			}
			if err := c.view.retainedEventCursors(ctx, req, work, scratch, collect); err != nil {
				return err
			}
		} else if err := scanRuns(collect); err != nil {
			return err
		}
		return matches.items.deliver(ctx, req.Filter, work, visit)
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

func bulkEventClassOnly(req httpapi.EventRequest) bool {
	class := req.Filter.ClassUID
	return req.Limit >= eventMatchPoolMin && (class == ingest.Authentication || class == ingest.ProcessActivity) &&
		req.Filter == (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: class}})
}

func (v *retainedView) eventCursors(ctx context.Context, req httpapi.EventRequest,
	work *store.QueryWork, scratch *history.EventCandidateScratch, visit func(ingest.EventCursor, *retainedView) error,
) error {
	defer trace.StartRegion(ctx, "events candidate planning").End()
	if err := v.tailEventCursors(ctx, req, work, visit); err != nil {
		return err
	}
	return v.retainedEventCursors(ctx, req, work, scratch, visit)
}

func (v *retainedView) tailEventCursors(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork,
	visit func(ingest.EventCursor, *retainedView) error,
) error {
	defer trace.StartRegion(ctx, "events WAL planning").End()
	filter := req.Filter
	pruneKey := filter.TailIndexKey()
	key := pruneKey
	if filter.SourceIP != "" &&
		(filter.ClassUID == ingest.Authentication && filter.User != "" ||
			filter.ClassUID == ingest.ProcessActivity && filter.CommandLine != "") {
		// The address can rule out a frame. Within a surviving frame,
		// seek the exact user or command so a shared address does not
		// make every event at that address an original read.
		filter.SourceIP = ""
		key = filter.TailIndexKey()
	}
	return v.tail.EventCandidateRuns(ctx, req.Start, req.End, pruneKey, work, func(run ingest.EventRun) error {
		return v.visitEventRun(ctx, req, work, key, run, visit)
	})
}

func (v *retainedView) retainedEventCursors(ctx context.Context, req httpapi.EventRequest,
	work *store.QueryWork, scratch *history.EventCandidateScratch, visit func(ingest.EventCursor, *retainedView) error,
) error {
	if v.point.NextOrdinal == 0 {
		return ctx.Err()
	}
	defer trace.StartRegion(ctx, "events retained planning").End()
	filter := req.Filter
	if v.s.policy.archive != nil && v.reader.RemoteOverlap(req.Start, req.End) {
		ctx = history.WithRemoteEventFilter(ctx, filter)
	}
	// A user or command lookup can use the exact retained range even
	// when the caller also supplies an address. The final check applies
	// both predicates, including when an archive must reproject originals.
	if key, ok := filter.ExactFieldKey(); ok {
		return v.reader.ExactFieldEventRuns(ctx, req.Start, req.End, key, work, scratch, func(run ingest.EventRun) error {
			return v.visitEventRun(ctx, req, work, key, run, visit)
		})
	}
	key := filter.IndexKey()
	add := func(run ingest.EventRun) error { return v.visitEventRun(ctx, req, work, key, run, visit) }
	classRange := req.Limit > 0 && (filter.ClassUID == ingest.ProcessActivity ||
		filter.ClassUID == ingest.Authentication && filter.Status == 0)
	httpPath := filter.ClassUID == ingest.HTTPActivity && filter.Path != ""
	if filter.SourceIP == "" && (classRange || httpPath) {
		return v.reader.EventQueryRuns(ctx, req.Start, req.End, key, filter.EventFilter, work, scratch, add)
	}
	return v.reader.EventCandidateRuns(ctx, req.Start, req.End, work, scratch, add)
}

func (v *retainedView) visitEventRun(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork,
	key uint64, run ingest.EventRun, visit func(ingest.EventCursor, *retainedView) error,
) error {
	cursor, err := run.Candidates(ctx, key, req.Start, req.End, work)
	if err != nil {
		return err
	}
	return visit(cursor, v)
}

// An event match keeps its position and source within the capture. It can
// also retain short decoded values within the per-match reservation.
type eventMatch struct {
	posting   ingest.Posting
	offset    uint64
	load      func(ingest.Posting, *store.QueryWork) (store.Row, error)
	project   func(ingest.Posting, *store.QueryWork) (ingest.OCSFEvent, error)
	projector *ingest.EventProjector
	values    httpapi.EventRow
}

func compareEventMatches(a, b *eventMatch) int {
	return compareEventPositions(a.posting, a.offset, b.posting, b.offset)
}

func compareEventPositions(a ingest.Posting, aOffset uint64, b ingest.Posting, bOffset uint64) int {
	a.Ordinal += aOffset
	b.Ordinal += bOffset
	return ingest.ComparePostings(a, b)
}

type eventMatches struct {
	items     eventMatchHeap
	heapReady bool
}

type eventMatchHeap []eventMatch

// Bulk queries reuse two bounded heaps. Clearing the populated slots
// releases the locators, pinned readers and retained match values.
const (
	eventMatchPoolMin = 128
	eventMatchPoolMax = 1000
)

var eventMatchPool = make(chan eventMatchHeap, 2)

func acquireEventMatches(limit int) eventMatchHeap {
	if limit < eventMatchPoolMin || limit > eventMatchPoolMax {
		return make(eventMatchHeap, 0, limit)
	}
	select {
	case items := <-eventMatchPool:
		if cap(items) == limit {
			return items
		}
	default:
	}
	return make(eventMatchHeap, 0, limit)
}

func releaseEventMatches(items eventMatchHeap) {
	if cap(items) < eventMatchPoolMin || cap(items) > eventMatchPoolMax {
		return
	}
	clear(items)
	select {
	case eventMatchPool <- items[:0]:
	default:
	}
}

func (h eventMatchHeap) Len() int           { return len(h) }
func (h eventMatchHeap) Less(i, j int) bool { return compareEventMatches(&h[i], &h[j]) > 0 }
func (h eventMatchHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *eventMatchHeap) Push(v any)        { *h = append(*h, v.(eventMatch)) }
func (h *eventMatchHeap) Pop() any {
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
		full := len(h.items) == req.Limit
		if full {
			// Build the heap only if another candidate can compete for
			// a slot. Previous insertion charges cover this linear build.
			// Once a posting loses to the latest selected row, the rest
			// of this ordered run cannot enter the result.
			if !h.heapReady {
				heap.Init(&h.items)
				h.heapReady = true
			}
			root := &h.items[0]
			if compareEventPositions(p, view.offset, root.posting, root.offset) >= 0 {
				return nil
			}
		}
		match := eventMatch{posting: p, offset: view.offset, load: cursor.Run.Load, project: cursor.Run.Project, projector: view.projector}
		row, event, projected, err := match.value(ctx, work)
		if err != nil {
			return err
		}
		if !projected || !req.Filter.Matches(event) {
			continue
		}
		if err := work.Charge(2 * uint64(bits.Len(uint(len(h.items)+1)))); err != nil {
			return err
		}
		if h.items == nil {
			h.items = acquireEventMatches(req.Limit)
		}
		slot := len(h.items)
		if full {
			slot = 0
			h.items[slot] = match
		} else {
			h.items = append(h.items, match)
		}
		if err := h.items[slot].keepValues(row, event, work); err != nil {
			return err
		}
		if full {
			heap.Fix(&h.items, 0)
		}
	}
}

func (h eventMatchHeap) deliver(ctx context.Context, filter ingest.OCSFFilter, work *store.QueryWork, visit func(httpapi.EventRow) error) error {
	if err := work.Charge(uint64(len(h)) * (1 + 4*uint64(bits.Len(uint(len(h)))))); err != nil {
		return err
	}
	if len(h) > 1 {
		ascending := sort.Reverse(h)
		if !sort.IsSorted(ascending) {
			sort.Sort(ascending)
		}
	}
	for i := range h {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, ok, err := h[i].row(ctx, filter, work)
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
		locator := eventMatch{posting: first.posting, offset: first.offset, load: run.Load, project: run.Project, projector: first.projector}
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

func (m *eventMatch) keepValues(row store.Row, event ingest.OCSFEvent, work *store.QueryWork) error {
	fields := [...]*string{&row.Line, &event.User, &event.SourceIP, &event.Method,
		&event.Path, &event.ActorUID, &event.UserUID, &event.CommandLine}
	var textBytes int
	for _, field := range fields {
		textBytes += len(*field)
	}
	if textBytes > eventMatchTextBytes {
		return nil
	}
	// Pack kept text into one allocation. This bounds backing even
	// when fields are substrings of WAL decoder buffers or mappings.
	if err := work.Charge(uint64(textBytes)); err != nil {
		return err
	}
	if m.project != nil {
		// Retained sidecar projections return independently owned
		// strings, including fields decoded from the shared text table.
		m.values = httpapi.EventRow{Event: event}
		return nil
	}
	var text strings.Builder
	text.Grow(textBytes)
	for _, field := range fields {
		if *field != "" {
			start := text.Len()
			text.WriteString(*field)
			*field = text.String()[start:]
		}
	}
	m.values = httpapi.EventRow{Raw: row, Event: event}
	return nil
}

func (m *eventMatch) row(ctx context.Context, filter ingest.OCSFFilter, work *store.QueryWork) (httpapi.EventRow, bool, error) {
	if m.values.Event.ClassUID != 0 {
		value := m.values
		if m.project != nil {
			row, err := m.rawLine(ctx, work)
			value.Raw = row
			return value, err == nil, err
		}
		return value, true, nil
	}
	row, event, ok, err := m.value(ctx, work)
	if err != nil || !ok || !filter.Matches(event) {
		return httpapi.EventRow{}, false, err
	}
	if m.project != nil {
		row, err = m.rawLine(ctx, work)
	}
	return httpapi.EventRow{Raw: row, Event: event}, err == nil, err
}

func (m *eventMatch) value(ctx context.Context, work *store.QueryWork) (store.Row, ingest.OCSFEvent, bool, error) {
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

func (m *eventMatch) rawLine(ctx context.Context, work *store.QueryWork) (store.Row, error) {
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
