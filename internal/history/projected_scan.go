package history

import (
	"container/heap"
	"context"
	"errors"
	"math/bits"
	"os"
	"sort"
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

// ProjectedScanBytes bounds scan-owned scratch. Output retained by the visitor
// and the scratch for optional ReadProjectedLine calls are separate.
func (r *Reader) ProjectedScanBytes() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gen == nil {
		return 0
	}
	g := r.gen
	var size int
	for i := range g.segments {
		s := &g.segments[i]
		size = max(size, r.mapping.segment(s, i).projection.maxRecordBytes)
	}
	return checkpoint.PackedScratchBytes + 2*projectedPageBytes + uint64(len(g.segments))*512 + 3*uint64(size)
}

// ScanProjectedEvents visits exact matches in timestamp and append order in
// [start,end). It reads only the verified typed sidecars. Charge work for each
// page decoded, exact predicate evaluation, and heap operation. The visitor
// may stop the scan by returning an error and may retain the values it receives.
func (r *Reader) ScanProjectedEvents(ctx context.Context, start, end time.Time, filter ingest.OCSFFilter,
	work *store.QueryWork, visit func(ProjectedEvent) error,
) (err error) {
	if visit == nil {
		return errors.New("nil projected event visitor")
	}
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
	if err := ctx.Err(); err != nil {
		return err
	}
	if !start.Before(end) {
		return work.Charge()
	}
	scan := projectionScan{start: start, end: end, filter: filter, work: work, next: g.info.Boundary.NextOrdinal}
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
		if len(p.pages) == 0 {
			continue
		}
		if err := work.Charge(uint64(bits.Len(uint(len(p.pages))))); err != nil {
			return err
		}
		run := &projectionRun{index: p, segment: s, segmentID: i}
		run.next.page = sort.Search(len(p.pages), func(i int) bool { return !p.pages[i].lastTime.Before(start) })
		ok, err := scan.advance(ctx, run)
		if err != nil {
			return err
		}
		if ok {
			runs = append(runs, run)
		}
	}
	if err := work.Charge(2 * uint64(len(runs))); err != nil {
		return err
	}
	heap.Init(&runs)
	for len(runs) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		run := runs[0]
		row, _, err := scan.decode(run, run.match)
		if err != nil {
			return err
		}
		position := EventPosition{g.info.ID, run.segmentID, row.at, row.key}
		if err := visit(ProjectedEvent{row.key.Time, row.key.Ordinal, row.event, position}); err != nil {
			return err
		}
		ok, err := scan.advance(ctx, run)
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
}

func (s *projectionScan) decode(r *projectionRun, at projectionLocation) (projectedRow, projectionLocation, error) {
	page := r.index.pages[at.page]
	if s.run != r || s.page != at.page {
		if err := chargeProjectionPage(s.work, page); err != nil {
			return projectedRow{}, at, err
		}
		data, err := s.codec.decode(r.index.readAt, page)
		if err != nil {
			return projectedRow{}, at, err
		}
		s.run, s.page, s.plain = r, at.page, data
	}
	// Reserve the record work before allocating projected strings. A fully
	// decoded page already paid for its bytes, and this charge covers each
	// candidate's field comparisons and visitor dispatch.
	if err := s.work.Charge(1); err != nil {
		return projectedRow{}, at, err
	}
	in := projectInput{data: s.plain[at.offset:], work: s.work, texts: r.index.texts, read: r.index.readAt}
	row, err := at.state.decode(&in, r.segment, s.next)
	if in.err != nil {
		return projectedRow{}, at, in.err
	}
	if err != nil {
		return projectedRow{}, at, err
	}
	at.row++
	at.offset = len(s.plain) - len(in.data)
	if at.row == page.count {
		at = projectionLocation{page: at.page + 1}
	}
	return row, at, nil
}

func (s *projectionScan) advance(ctx context.Context, r *projectionRun) (bool, error) {
	for r.next.page < len(r.index.pages) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		at := r.next
		row, next, err := s.decode(r, at)
		if err != nil {
			return false, err
		}
		r.next = next
		if !row.key.Time.Before(s.end) {
			return false, nil
		}
		if !row.key.Time.Before(s.start) && s.filter.Matches(row.event) {
			r.key, r.match = row.key, at
			return true, nil
		}
	}
	return false, nil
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
