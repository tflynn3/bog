package history

import (
	"container/heap"
	"context"
	"errors"
	"math/bits"
	"os"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

// ProjectedEvent has the exact typed fields from the reader's pinned
// projector. Position identifies the immutable raw row within that reader.
type ProjectedEvent struct {
	Time     time.Time
	Ordinal  uint64
	Event    ingest.OCSFEvent
	Position EventPosition
}

// EventPosition is valid for the generation that issued it. Its encoding is
// private and may change with the block format.
type EventPosition struct {
	generation GenerationID
	segment    int
	at         checkpoint.BlockPosition
	key        Position
}

// A projection codec can hold an encoded page, a decoded frame, a rebuilt
// row page and one bounded Zstd workspace. The frame window is one page.
const projectionDecodeScratchBytes = checkpoint.PackedScratchBytes + 3*projectedPageBytes

// ProjectedScanBytes bounds scan-owned scratch. Output retained by the visitor
// and the scratch for optional ReadProjectedLine calls are separate.
func (r *Reader) ProjectedScanBytes() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return projectedScanBytes(r.gen, r.mapping)
}

// ProjectedScanBytes observes the current generation's scan bound without
// acquiring a pin. Recheck it against the reader used for the scan.
func (c *Catalog) ProjectedScanBytes() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return projectedScanBytes(c.current, c.mapping)
}

// ScanProjectedClassWindow reads a class-only window directly from projection
// pages when a single retained segment supplies all eligible events and every
// projection in that segment belongs to the requested class. The caller has
// ruled out other sources for the response and owns the serial scratch.
// A false result leaves the visitor untouched so the caller can use postings.
func (r *Reader) ScanProjectedClassWindow(ctx context.Context, start, end time.Time, class, limit int,
	work *store.QueryWork, scratch *EventCandidateScratch, visit func(store.Row, ingest.OCSFEvent) error,
) (bool, error) {
	if visit == nil {
		return false, errors.New("nil event visitor")
	}
	var handled bool
	err := r.withProjectedGeneration(func(g *generation, mapping mappingEvents) error {
		var err error
		handled, err = scanProjectedClassWindow(ctx, g, mapping, start, end, class, limit, work, scratch, visit)
		return err
	})
	return handled, err
}

func scanProjectedClassWindow(ctx context.Context, g *generation, mapping mappingEvents, start, end time.Time, class, limit int,
	work *store.QueryWork, scratch *EventCandidateScratch, visit func(store.Row, ingest.OCSFEvent) error,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var seg *segment
	var index projectedIndex
	for i := range g.segments {
		if err := work.Charge(1); err != nil {
			return false, err
		}
		s := &g.segments[i]
		if s.hi.Before(start) || !s.lo.Before(end) {
			continue
		}
		events := mapping.segment(s, i)
		if events.count == 0 {
			continue
		}
		if seg != nil || !events.projection.dense {
			return false, nil
		}
		seg, index = s, events.projection
	}
	if seg == nil {
		return true, nil
	}
	p := projectedPostings{index: &index, segment: seg, scratch: scratch, work: work,
		next: g.info.Boundary.NextOrdinal, scanRange: true}
	classRange, err := p.exactRange((ingest.EventFilter{ClassUID: class}).IndexKey())
	if err != nil || classRange.count != index.rows {
		return false, err
	}
	first, err := p.findLocatorPage(work, func(page projectedPage) bool { return page.lastTime.Before(start) })
	if err != nil {
		return true, err
	}
	source := eventSegmentSource{seg: seg, dir: g.dir}
	for i := first; i < index.pageCount(false) && limit > 0; i++ {
		page, err := p.pageAt(i, false, work)
		if err != nil {
			return true, err
		}
		if err := p.loadLocatorPage(page); err != nil {
			return true, err
		}
		// Consume this page in order. Random-access lookups memoize
		// every row's decoder state and offset for possible later seeks.
		var state projectionState
		in := projectInput{data: scratch.data, index: &index, work: work, read: index.readAt}
		for j := 0; j < page.count && limit > 0; j++ {
			if err := ctx.Err(); err != nil {
				return true, err
			}
			if err := work.Charge(1); err != nil {
				return true, err
			}
			row, err := state.decode(&in, seg, p.next)
			if in.err != nil {
				return true, in.err
			}
			if err != nil {
				return true, err
			}
			if !row.key.Time.Before(end) {
				return true, ctx.Err()
			}
			if row.key.Time.Before(start) || row.event.ClassUID != class {
				continue
			}
			region := trace.StartRegion(ctx, "events raw line")
			raw, err := scratch.raw.loadRange(source, row.posting(0, page.first+j), work)
			region.End()
			if err != nil {
				return true, err
			}
			if err := visit(raw, row.event); err != nil {
				return true, err
			}
			limit--
		}
	}
	return true, ctx.Err()
}

func projectedScanBytes(g *generation, mapping mappingEvents) uint64 {
	if g == nil {
		return 0
	}
	var size int
	for i := range g.segments {
		size = max(size, mapping.segment(&g.segments[i], i).projection.maxRecordBytes)
	}
	return projectionDecodeScratchBytes + uint64(len(g.segments))*512 + 3*uint64(size)
}

// ScanProjectedEvents visits exact matches in timestamp and append order in
// [start,end). It reads only the verified typed sidecars. Charge work for each
// page decoded, exact predicate evaluation, and heap operation. The visitor
// may stop the scan by returning an error and may retain the values it receives.
func (r *Reader) ScanProjectedEvents(ctx context.Context, start, end time.Time, filter ingest.OCSFFilter,
	work *store.QueryWork, visit func(ProjectedEvent) error,
) error {
	if visit == nil {
		return errors.New("nil projected event visitor")
	}
	return r.scanProjectedEvents(ctx, start, end, filter, work, true, visit)
}

// VisitProjectedEvents visits all exact typed matches in [start,end) in
// segment order. Each relevant page is decoded once, without opening raw
// segments. The visitor borrows the fields for one call.
func (r *Reader) VisitProjectedEvents(ctx context.Context, start, end time.Time, filter ingest.OCSFFilter,
	work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error,
) error {
	if visit == nil {
		return errors.New("nil projected event visitor")
	}
	return r.scanProjectedEvents(ctx, start, end, filter, work, false, func(e ProjectedEvent) error {
		return visit(e.Time, e.Event)
	})
}

func (r *Reader) withProjectedGeneration(scan func(*generation, mappingEvents) error) (err error) {
	r.mu.Lock()
	if r.gen == nil {
		r.mu.Unlock()
		return os.ErrClosed
	}
	if !r.deadline.IsZero() && !time.Now().Before(r.deadline) {
		r.mu.Unlock()
		return &ExpiredError{ID: r.info.ID}
	}
	g, mapping := r.gen, r.mapping
	g.refs.Add(1)
	if mapping.cache != nil {
		mapping.cache.retain()
	}
	var charge *checkpoint.Reservation
	if r.charge != nil {
		charge = r.charge.Retain()
	}
	r.mu.Unlock()
	defer func() {
		if charge != nil {
			charge.Release()
		}
		err = errors.Join(err, g.release(), mapping.cache.release())
	}()
	return scan(g, mapping)
}

func (r *Reader) scanProjectedEvents(ctx context.Context, start, end time.Time, filter ingest.OCSFFilter,
	work *store.QueryWork, ordered bool, visit func(ProjectedEvent) error,
) error {
	return r.withProjectedGeneration(func(g *generation, mapping mappingEvents) error {
		return scanProjectedEvents(ctx, g, mapping, start, end, filter, work, ordered, visit)
	})
}

func scanProjectedEvents(ctx context.Context, g *generation, mapping mappingEvents, start, end time.Time, filter ingest.OCSFFilter,
	work *store.QueryWork, ordered bool, visit func(ProjectedEvent) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !start.Before(end) {
		return work.Charge()
	}
	scan := projectionScan{start: start, end: end, filter: filter, work: work, next: g.info.Boundary.NextOrdinal}
	defer func() {
		if scan.codec.decoder != nil {
			scan.codec.decoder.Close()
		}
	}()
	if err := work.Charge(uint64(len(filter.User)), uint64(len(filter.Path)), uint64(len(filter.SourceIP)),
		uint64(len(filter.ActorUID)), uint64(len(filter.UserUID)), uint64(len(filter.CommandLine))); err != nil {
		return err
	}
	var runs projectedHeap
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		s := &g.segments[i]
		if s.hi.Before(start) || !s.lo.Before(end) {
			continue
		}
		p := mapping.segment(s, i).projection
		if p.pageCount(false) == 0 {
			continue
		}
		first, err := p.findPage(false, work, func(page projectedPage) bool { return page.lastTime.Before(start) })
		if err != nil {
			return err
		}
		run := &projectionRun{index: p, segment: s, segmentID: i}
		run.next.page = first
		if !ordered {
			if err := scan.visitRun(ctx, run, g.info.ID, visit); err != nil {
				return err
			}
			continue
		}
		_, ok, err := scan.advance(ctx, run)
		if err != nil {
			return err
		}
		if ok {
			runs = append(runs, run)
		}
	}
	if ordered {
		if err := scan.visitOrdered(ctx, runs, g.info.ID, visit); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return work.Charge()
}

func (s *projectionScan) visitOrdered(ctx context.Context, runs projectedHeap, id GenerationID, visit func(ProjectedEvent) error) error {
	if err := s.work.Charge(2 * uint64(len(runs))); err != nil {
		return err
	}
	heap.Init(&runs)
	for len(runs) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		run := runs[0]
		row, _, err := s.decode(run, run.match)
		if err != nil {
			return err
		}
		if err := visit(run.event(id, row)); err != nil {
			return err
		}
		_, ok, err := s.advance(ctx, run)
		if err != nil {
			return err
		}
		if err := s.work.Charge(1 + 2*uint64(bits.Len(uint(len(runs))))); err != nil {
			return err
		}
		if ok {
			heap.Fix(&runs, 0)
		} else {
			heap.Pop(&runs)
		}
	}
	return nil
}

func (s *projectionScan) visitRun(ctx context.Context, run *projectionRun, id GenerationID, visit func(ProjectedEvent) error) error {
	for {
		row, ok, err := s.advance(ctx, run)
		if err != nil || !ok {
			return err
		}
		if err := visit(run.event(id, row)); err != nil {
			return err
		}
	}
}

type projectionLocation struct {
	page, row, offset int
	state             projectionState
}

type projectionRun struct {
	index       projectedIndex
	segment     *segment
	segmentID   int
	key         Position
	next, match projectionLocation
}

func (r *projectionRun) event(id GenerationID, row projectedRow) ProjectedEvent {
	position := EventPosition{id, r.segmentID, row.at, row.key}
	return ProjectedEvent{row.key.Time, row.key.Ordinal, row.event, position}
}

type projectedHeap []*projectionRun

func (h projectedHeap) Len() int           { return len(h) }
func (h projectedHeap) Less(i, j int) bool { return h[i].key.less(h[j].key) }
func (h projectedHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *projectedHeap) Push(v any)        { *h = append(*h, v.(*projectionRun)) }
func (h *projectedHeap) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return v
}

type projectionScan struct {
	start, end time.Time
	filter     ingest.OCSFFilter
	work       *store.QueryWork
	next       uint64
	codec      projectionCodec
	run        *projectionRun
	page       int
	plain      []byte
	pageInfo   projectedPage
}

func (s *projectionScan) decode(r *projectionRun, at projectionLocation) (projectedRow, projectionLocation, error) {
	if s.run != r || s.page != at.page {
		page, err := r.index.pageAt(at.page, false, s.work)
		if err != nil {
			return projectedRow{}, at, err
		}
		if err := chargeProjectionPage(s.work, page); err != nil {
			return projectedRow{}, at, err
		}
		data, err := s.codec.decode(r.index.readAt, page)
		if err != nil {
			return projectedRow{}, at, err
		}
		s.run, s.page, s.plain, s.pageInfo = r, at.page, data, page
	}
	// Reserve the record work before allocating projected strings. A fully
	// decoded page already paid for its bytes, and this charge covers each
	// candidate's field comparisons and visitor dispatch.
	if err := s.work.Charge(1); err != nil {
		return projectedRow{}, at, err
	}
	in := projectInput{data: s.plain[at.offset:], work: s.work, index: &r.index, read: r.index.readAt}
	row, err := at.state.decode(&in, r.segment, s.next)
	if in.err != nil {
		return projectedRow{}, at, in.err
	}
	if err != nil {
		return projectedRow{}, at, err
	}
	at.row++
	at.offset = len(s.plain) - len(in.data)
	if at.row == s.pageInfo.count {
		at = projectionLocation{page: at.page + 1}
	}
	return row, at, nil
}

func (s *projectionScan) advance(ctx context.Context, r *projectionRun) (projectedRow, bool, error) {
	for r.next.page < r.index.pageCount(false) {
		if err := ctx.Err(); err != nil {
			return projectedRow{}, false, err
		}
		at := r.next
		row, next, err := s.decode(r, at)
		if err != nil {
			return projectedRow{}, false, err
		}
		r.next = next
		if !row.key.Time.Before(s.end) {
			break
		}
		if !row.key.Time.Before(s.start) && s.filter.Matches(row.event) {
			r.key, r.match = row.key, at
			return row, true, nil
		}
	}
	return projectedRow{}, false, nil
}

// ReadProjectedLine resolves a position from ScanProjectedEvents through the
// captured raw segment. Search and count callers can defer this step until
// they have selected rows to deliver.
func (r *Reader) ReadProjectedLine(ctx context.Context, at EventPosition, work *store.QueryWork) (row store.Row, err error) {
	err = r.withScanGeneration(func(g *generation) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if at.generation != g.info.ID || at.segment < 0 || at.segment >= len(g.segments) {
			return errors.New("projected event position is outside the retained generation")
		}
		offset, skip := at.at.Coordinates()
		s := &g.segments[at.segment]
		src := eventSegmentSource{seg: s, dir: g.dir}
		scratch := checkpoint.NewIndexedBlockScratch(work)
		var err error
		row, err = src.load(ingest.Posting{
			Ordinal: at.key.Ordinal, Seconds: at.key.Time.Unix(), Nanos: uint32(at.key.Time.Nanosecond()), Offset: offset, Aux: skip,
		}, work, &scratch)
		return err
	})
	return row, err
}
