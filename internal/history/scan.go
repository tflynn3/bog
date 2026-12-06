package history

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"io"
	"math"
	"math/bits"
	"os"
	"runtime/trace"
	"slices"
	"sort"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

const readPageSize = 4 << 10

// Cache one idle decoder across paged scans. A concurrent scan with no
// decoder available owns a separate instance under its scan reservation.
var scanBlockScratch = make(chan *checkpoint.BlockScratch, 1)

// Position is a row's timestamp and zero-based append ordinal.
type Position struct {
	Time    time.Time
	Ordinal uint64
}

func (p Position) less(q Position) bool {
	if p.Time.Equal(q.Time) {
		return p.Ordinal < q.Ordinal
	}
	return p.Time.Before(q.Time)
}

// Query specifies a half-open interval [Start, End) and an exact, case-sensitive
// substring match. After, if set, excludes keys up to and including that key.
// After is a lower bound. Snapshot and cursor validation belongs to the caller.
type Query struct {
	Start, End time.Time
	Contains   string
	After      *Position
}

// ScanRestartBytes bounds restart storage for a scan of the current
// generation in [start, end).
func (c *Catalog) ScanRestartBytes(start, end time.Time) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current.scanRestartBytes(start, end)
}

// OverlapsTime is a conservative range check on the pinned segments.
func (r *Reader) OverlapsTime(start, end time.Time, work *store.QueryWork) (bool, error) {
	var overlap bool
	err := r.withScanGeneration(func(g *generation) error {
		for i := range g.segments {
			if err := work.Charge(1); err != nil {
				return err
			}
			s := &g.segments[i]
			if !s.hi.Before(start) && s.lo.Before(end) {
				overlap = true
				break
			}
		}
		return nil
	})
	return overlap, err
}

// ScanRestartBytes bounds restart storage for a scan of this pinned view.
func (r *Reader) ScanRestartBytes(start, end time.Time) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen.scanRestartBytes(start, end)
}

func (g *generation) scanRestartBytes(start, end time.Time) uint64 {
	if g == nil || !start.Before(end) {
		return 0
	}
	var total uint64
	archiveHeads := 0
	remote := false
	rawPages := false
	var searchBytes uint64
	for i := range g.segments {
		s := &g.segments[i]
		if !s.hi.Before(start) && s.lo.Before(end) {
			rawPages = rawPages || len(s.search) != 0 && len(s.search[0].pages) != 0
			if s.remote != nil || g.boundedArchiveScan() && s.archiveRows != 0 {
				remote = remote || s.remote != nil
				if s.remote != nil {
					searchBytes = max(searchBytes, s.remote.searchScanBytes())
				}
				archiveHeads++
			} else {
				total += s.block.RestartBytes()
			}
		}
	}
	total += archiveScanBytes(archiveHeads)
	if remote {
		total += ArchiveRangeSize + searchBytes
	}
	if archiveHeads > 1 {
		// Interleaved runs can keep a second decoder and verified source
		// active. The packed codec itself is still shared.
		total += archiveScanBytes(1)
		if remote {
			total += ArchiveRangeSize + searchBytes
		}
	}
	if total != 0 && g.info.PackedRows != 0 {
		total += checkpoint.PackedScratchBytes
	}
	if rawPages {
		// A mixed scan can hold the page decoder alongside block scratch.
		total += checkpoint.PackedScratchBytes + rawPageBytes
	}
	return total
}

// Scan visits matching rows in timestamp and append-ordinal order. Lines passed
// to visit are safe to retain. A visit or I/O error stops the scan.
func (r *Reader) Scan(ctx context.Context, q Query, visit func(checkpoint.BlockRow) error) error {
	return r.ScanWithWork(ctx, q, visit, nil)
}

// ScanWithWork has the same ordered visitor contract as Scan. It charges one
// unit per segment considered, a worst-case binary seek cost per overlapping
// segment, and one unit per row header and candidate line byte examined.
// For indexed ranges it also charges probe preparation, the range seek,
// each range considered or skipped, and the bit tests. Nonmatches and
// lookahead also consume work. A nil meter allows unlimited work. On error,
// the caller decides whether to discard rows already visited.
func (r *Reader) ScanWithWork(ctx context.Context, q Query, visit func(checkpoint.BlockRow) error, work *store.QueryWork) error {
	return r.withScanGeneration(func(g *generation) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(); err != nil {
			return err
		}
		if !q.Start.Before(q.End) || len(q.Contains) > checkpoint.MaxLineSize {
			return nil
		}
		if visit == nil {
			return errors.New("nil history visitor")
		}
		return g.scan(ctx, q, visit, work)
	})
}

func (r *Reader) withScanGeneration(scan func(*generation) error) (err error) {
	r.mu.Lock()
	if !r.deadline.IsZero() && !time.Now().Before(r.deadline) {
		r.mu.Unlock()
		return &ExpiredError{ID: r.info.ID}
	}
	g := r.gen
	if g == nil {
		r.mu.Unlock()
		return os.ErrClosed
	}
	var charge *checkpoint.Reservation
	if r.charge != nil {
		charge = r.charge.Retain()
	}
	g.refs.Add(1)
	r.mu.Unlock()
	if charge != nil {
		defer charge.Release()
	}
	defer func() {
		if closeErr := g.release(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	return scan(g)
}

func (g *generation) scan(ctx context.Context, q Query, visit func(checkpoint.BlockRow) error, work *store.QueryWork) error {
	lower := Position{Time: q.Start.UTC()}
	strict := false
	if q.After != nil {
		after := Position{Time: q.After.Time.UTC(), Ordinal: q.After.Ordinal}
		if !after.less(lower) {
			lower, strict = after, true
		}
	}
	end := q.End.UTC()
	if !lower.Time.Before(end) {
		return nil
	}

	if used, err := g.tryRawPages(ctx, lower, strict, end, q.Contains, work, visit); used {
		return err
	}

	var h scanHeap
	var archived rawArchiveScans
	bounded := g.boundedArchiveScan()
	grams, gramCount := archiveGrams(q.Contains)
	slices.Reverse(grams[:gramCount])
	var rawSearch remoteRawSearch
	if g.remoteRows != 0 {
		remoteGrams, count := remoteRawWindows(q.Contains)
		rawSearch = remoteRawSearch{start: lower.Time, grams: remoteGrams[:count]}
	}
	// Page heads and block cursors share probes, allocated on first use.
	pageProbes := rawPageProbes{literal: q.Contains}
	probes := &pageProbes.ranges
	var pageSignature uint64
	var pageScratch rawPageMergeCache
	defer pageScratch.release()
	var selectedPages, candidatePages, candidateRows, exactRuns, exactRows, indexedRuns, indexedRows int
	tracing := trace.IsEnabled()
	if tracing {
		defer func() {
			trace.Logf(ctx, "query.raw-heap", "pages=%d candidate_pages=%d candidate_rows=%d inflations=%d inflated_bytes=%d exact_runs=%d exact_rows=%d indexed_runs=%d indexed_rows=%d",
				selectedPages, candidatePages, candidateRows, pageScratch.inflations, pageScratch.inflatedBytes, exactRuns, exactRows, indexedRuns, indexedRows)
		}()
	}
	advanceRaw := func(c *rawPageCursor) (bool, error) {
		prior := c.page
		ready, err := c.advance(ctx, lower, strict, end, *probes, pageSignature, work)
		if tracing && ready && c.page != prior {
			candidatePages++
		}
		return ready, err
	}
	var scratch *checkpoint.BlockScratch
	decodeScratch := func(s *segment) *checkpoint.BlockScratch {
		if scratch == nil && s.block.Info.DictionaryRows != 0 {
			select {
			case scratch = <-scanBlockScratch:
			default:
				scratch = new(checkpoint.BlockScratch)
			}
			scratch.Work = work
		}
		return scratch
	}
	defer func() {
		if scratch != nil {
			scratch.Work = nil
			select {
			case scanBlockScratch <- scratch:
			default:
			}
		}
	}()
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		s := &g.segments[i]
		if s.hi.Before(lower.Time) || !s.lo.Before(end) {
			continue
		}
		if len(s.search) != 0 && len(s.search[0].pages) != 0 {
			limit := math.MaxInt
			if q.Contains == "" {
				limit = rawWindowPages
			}
			pages, wide, err := rawPagesInRange(s.search[0].pages, lower, strict, end, limit, work)
			if err != nil {
				return err
			}
			if !wide {
				if err := s.checkIdentity(g.dir); err != nil {
					return err
				}
				if len(pages) == 0 {
					continue
				}
				if q.Contains != "" {
					if err := pageProbes.prepareRanges(work); err != nil {
						return err
					}
					if pageSignature == 0 && gramCount != 0 {
						if err := work.Charge(uint64(gramCount)); err != nil {
							return err
						}
						pageSignature = rawPageQueryGrams(q.Contains)
					}
				}
				c := &rawPageCursor{source: rawPageSource{s, pages}, rangeID: -1}
				selectedPages += len(pages)
				ready, err := advanceRaw(c)
				if err != nil {
					return err
				}
				if ready {
					h = append(h, scanHead{raw: c})
				}
				continue
			}
		}
		if len(s.search) == 0 {
			mayContain, err := s.rawIndexMayContain(g.dir, grams[:gramCount], work)
			if err != nil {
				return err
			}
			if !mayContain {
				continue
			}
		}
		if s.remote != nil || bounded && s.archiveRows != 0 {
			key := lower
			if s.lo.After(key.Time) {
				key = Position{Time: s.lo}
			}
			useIndex := s.remote != nil && s.remote.search.Bytes != 0 &&
				(gramCount != 0 || lower.Time.After(s.lo) || !s.hi.Before(end))
			h = append(h, scanHead{archive: s, archiveKey: key, indexed: useIndex})
			continue
		}
		if q.Contains == "" && s.lo.After(lower.Time) {
			if err := work.Charge(uint64(bits.Len(uint(len(s.points))))); err != nil {
				return err
			}
			if err := s.checkIdentity(g.dir); err != nil {
				return err
			}
			// Only the lower bound is needed until this segment reaches the
			// front. A short page can leave most of these segments unread.
			h = append(h, scanHead{pending: s})
			continue
		}
		c := new(cursor)
		exactRuns++
		if err := c.start(ctx, s, g.dir, lower, strict, end, &pageProbes, work, decodeScratch(s), nil); err != nil {
			return err
		}
		if c.ready {
			h = append(h, scanHead{active: c})
		}
	}
	heap.Init(&h)
	needle := []byte(q.Contains)
	var overflow []byte
	for len(h) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		head := &h[0]
		if raw := head.raw; raw != nil {
			if err := work.Charge(uint64(bits.Len(uint(len(h))))); err != nil {
				return err
			}
			line, err := pageScratch.line(raw, work)
			if err != nil {
				return err
			}
			candidateRows++
			if bytes.Contains(line, needle) {
				row := checkpoint.BlockRow{Row: store.Row{TS: raw.key.Time, Line: string(line)}, Ordinal: raw.key.Ordinal}
				if err := visit(row); err != nil {
					return err
				}
			}
			ready, err := advanceRaw(raw)
			if err != nil {
				return err
			}
			if ready {
				heap.Fix(&h, 0)
			} else {
				heap.Pop(&h)
			}
			continue
		}
		c := head.active
		if s := head.archive; s != nil {
			if err := work.Charge(1 + uint64(bits.Len(uint(len(h))))); err != nil {
				return err
			}
			scan := archived.forSegment(ctx, s, work)
			if head.indexed {
				if err := scan.indexed.open(ctx, g.dir, s, work); err != nil {
					return err
				}
			}
			if !head.archiveReady {
				c = &scan.cursor
				var err error
				if head.indexed {
					indexedRuns++
					err = c.startRemoteSearch(ctx, s, &scan.indexed, &rawSearch, lower, strict, end, work, decodeScratch(s))
				} else {
					exactRuns++
					err = c.start(ctx, s, g.dir, lower, strict, end, &pageProbes, work, decodeScratch(s), &scan.remote)
				}
				if err != nil {
					return err
				}
				if c.ready {
					head.park(c)
					heap.Fix(&h, 0)
				} else {
					heap.Pop(&h)
				}
				continue
			}
			var err error
			source := segmentSource{seg: s, dir: g.dir, remote: &scan.remote}
			if head.indexed {
				source.indexed = &scan.indexed.reader
			}
			c, err = scan.resume(head, source, &rawSearch, work, decodeScratch(s))
			if err != nil {
				return err
			}
		}
		if s := head.pending; s != nil {
			exactRuns++
			c = &cursor{source: segmentSource{seg: s, dir: g.dir}}
			c.decoder = s.block.Cursor(&c.source, s.block.Start())
			h[0] = scanHead{active: c}
			// The first row is already above the lower bound. Reorder the
			// heap by its exact key before emitting any equal-time rows.
			if err := c.advance(ctx, end, *probes, work, decodeScratch(s)); err != nil {
				return err
			}
		} else {
			if err := work.Charge(uint64(c.lineLen)); err != nil {
				return err
			}
			if cap(overflow) < c.lineLen {
				overflow = make([]byte, c.lineLen)
			}
			line := overflow[:c.lineLen]
			if err := c.decoder.ReadLine(line); err != nil {
				return segmentError(c.source.seg.name, err)
			}
			if tracing {
				if head.indexed {
					indexedRows++
				} else {
					exactRows++
				}
			}
			if bytes.Contains(line, needle) {
				row := checkpoint.BlockRow{Row: store.Row{TS: c.key.Time, Line: string(line)}, Ordinal: c.key.Ordinal}
				if err := visit(row); err != nil {
					return err
				}
			}
			if err := c.advance(ctx, end, *probes, work, scratch); err != nil {
				return err
			}
		}
		if c.ready {
			if head.archive != nil {
				head.park(c)
			}
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return work.Charge()
}

// A scan parks the remaining archive heads by position. Keeping the two
// most recent live cursors avoids re-seeking, decoding and authenticating
// the same bytes at every switch between overlapping timestamp ranges.
type rawArchiveScans struct {
	current, previous *rawArchiveScan
}

type rawArchiveScan struct {
	archiveScanCursor
	remote  archiveReadCache
	indexed remoteSearchWorkspace
}

func (s *rawArchiveScans) forSegment(ctx context.Context, seg *segment, work *store.QueryWork) *rawArchiveScan {
	if s.current != nil && s.current.cursor.source.seg != seg {
		if (s.previous != nil && s.previous.cursor.source.seg == seg) || s.current.cursor.ready {
			s.current, s.previous = s.previous, s.current
		}
	}
	if s.current == nil {
		s.current = &rawArchiveScan{remote: archiveReadCache{ctx: ctx, work: work}}
	}
	return s.current
}

type cursor struct {
	source    segmentSource
	decoder   checkpoint.BlockCursor
	key       Position
	lineLen   int
	nextRange int
	position  checkpoint.BlockPosition
	ready     bool
	search    *remoteRawSearch
	remoteAt  remoteSearchPosition
}

func (c *cursor) start(ctx context.Context, s *segment, dir *os.File, lower Position, strict bool, end time.Time,
	probes *rawPageProbes, work *store.QueryWork, scratch *checkpoint.BlockScratch, remote *archiveReadCache,
) error {
	*c = cursor{source: segmentSource{seg: s, dir: dir, page: c.source.page[:0], remote: remote}}
	if err := work.Charge(uint64(bits.Len(uint(len(s.points))))); err != nil {
		return err
	}
	j := sort.Search(len(s.points), func(i int) bool { return !s.points[i].key.less(lower) })
	point := s.points[max(j-1, 0)]
	c.decoder = s.block.Cursor(&c.source, point.position)
	if probes.literal != "" && len(s.search) != 0 {
		if err := probes.prepareRanges(work); err != nil {
			return err
		}
		if err := work.Charge(uint64(bits.Len(uint(len(s.search))))); err != nil {
			return err
		}
		c.nextRange = s.firstSearchRange(lower, strict)
		if c.nextRange == len(s.search) || !s.search[c.nextRange].key.Time.Before(end) {
			return s.checkIdentity(dir)
		}
		if first := s.search[c.nextRange]; point.key.less(first.key) {
			c.decoder = s.block.Cursor(&c.source, first.position)
		}
		selected, err := c.selectRange(ctx, end, probes.ranges, work)
		if err != nil || !selected {
			return err
		}
	}
	return c.seek(ctx, lower, strict, end, probes.ranges, work, scratch)
}

func (c *cursor) seek(ctx context.Context, lower Position, strict bool, end time.Time, probes searchProbes, work *store.QueryWork, scratch *checkpoint.BlockScratch) error {
	for {
		if err := c.advance(ctx, end, probes, work, scratch); err != nil {
			return err
		}
		if !c.ready || lower.less(c.key) || (!strict && !c.key.less(lower)) {
			return nil
		}
	}
}

func (c *cursor) advance(ctx context.Context, end time.Time, probes searchProbes, work *store.QueryWork, scratch *checkpoint.BlockScratch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.ready = false
	if c.source.indexed != nil {
		if c.remoteAt.rows == 0 {
			point, ok, err := c.remoteAt.selectGroup(ctx, c.source.indexed.index, c.search.start, end, work,
				func(g *remoteSearchGroup) (bool, error) { return remoteRawCandidate(g, c.search.grams, work) })
			if err != nil || !ok {
				return err
			}
			if c.decoder.Position() != point {
				c.decoder = c.source.seg.block.Cursor(&c.source, point)
			}
		}
		c.remoteAt.rows--
	}
	if c.decoder.AtEnd() {
		return nil
	}
	ranges := c.source.seg.search
	if probes.short.Count() != 0 && c.nextRange < len(ranges) && c.decoder.Position() == ranges[c.nextRange].position {
		selected, err := c.selectRange(ctx, end, probes, work)
		if err != nil || !selected {
			return err
		}
	}
	if err := work.Charge(1); err != nil {
		return err
	}
	c.position = c.decoder.Position()
	row, err := c.decoder.Next(scratch)
	if err != nil {
		if errors.Is(err, store.ErrQueryWorkExhausted) {
			return err
		}
		return segmentError(c.source.seg.name, err)
	}
	c.key, c.lineLen, c.ready = Position{row.Time, row.Ordinal}, row.LineBytes, row.Time.Before(end)
	return nil
}

type segmentSource struct {
	seg        *segment
	dir        *os.File
	pinned     *os.File
	pageOffset int64
	page       []byte
	remote     *archiveReadCache
	indexed    *remoteSearchReader
}

func (c *segmentSource) ReadAt(b []byte, offset int64) (int, error) {
	if c.indexed != nil {
		return c.indexed.ReadAt(b, offset)
	}
	if c.seg.remote != nil {
		return c.remote.read(c.seg.remote, b, offset)
	}
	size := c.seg.encodedSize()
	if offset < 0 || int64(len(b)) > size-offset {
		return 0, io.ErrUnexpectedEOF
	}
	if offset >= c.pageOffset && offset-c.pageOffset+int64(len(b)) <= int64(len(c.page)) {
		return copy(b, c.page[offset-c.pageOffset:]), nil
	}
	if len(b) > readPageSize {
		if err := c.readAt(b, offset); err != nil {
			return 0, err
		}
		return len(b), nil
	}
	if c.page == nil {
		c.page = make([]byte, readPageSize)
	}
	c.page = c.page[:min(readPageSize, size-offset)]
	if err := c.readAt(c.page, offset); err != nil {
		return 0, err
	}
	c.pageOffset = offset
	return copy(b, c.page), nil
}

func (c *segmentSource) readAt(b []byte, offset int64) error {
	if c.pinned != nil {
		return readExactAt(c.pinned, b, offset)
	}
	return c.seg.readAt(c.dir, b, offset)
}

func (s *segment) readAt(dir *os.File, b []byte, offset int64) (err error) {
	if offset < 0 || int64(len(b)) > s.stat.Size()-offset {
		return corrupt(s.name, "read outside segment")
	}
	f, err := s.openCaptured(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := readExactAt(f, b, offset); err != nil {
		return segmentError(s.name, err)
	}
	return nil
}

func (s *segment) checkIdentity(dir *os.File) error {
	if s.remote != nil {
		return nil
	}
	same, err := sameNamedFile(dir, s.name, s.stat)
	if err != nil {
		return segmentError(s.name, err)
	}
	if !same {
		return corrupt(s.name, "segment file changed")
	}
	return nil
}

func (s *segment) openCaptured(dir *os.File) (*os.File, error) {
	f, info, err := openRegular(dir, s.name)
	if err != nil {
		return nil, segmentError(s.name, err)
	}
	if !sameSegment(s.stat, info) {
		return nil, errors.Join(corrupt(s.name, "segment file changed"), f.Close())
	}
	return f, nil
}

type scanHead struct {
	pending *segment
	active  *cursor
	raw     *rawPageCursor

	archive      *segment
	archiveKey   Position
	archiveAt    checkpoint.BlockPosition
	archiveRange int
	archiveReady bool
	indexed      bool
	remoteAt     remoteSearchPosition
}

func (h scanHead) key() Position {
	if h.raw != nil {
		return h.raw.key
	}
	if h.archive != nil {
		return h.archiveKey
	}
	if h.pending != nil {
		return Position{Time: h.pending.lo}
	}
	return h.active.key
}

type scanHeap []scanHead

func (h scanHeap) Len() int           { return len(h) }
func (h scanHeap) Less(i, j int) bool { return h[i].key().less(h[j].key()) }
func (h scanHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *scanHeap) Push(x any)        { *h = append(*h, x.(scanHead)) }

func (h *scanHeap) Pop() any {
	last := len(*h) - 1
	c := (*h)[last]
	(*h)[last] = scanHead{}
	*h = (*h)[:last]
	return c
}
