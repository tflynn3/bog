package history

import (
	"context"
	"hash/maphash"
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

const (
	searchRangeBytes = 64 << 10
	// Leave enough room for range indexes on full-sized packed advances.
	// The short bitmap allowance also bounds backing for long grams and
	// cached originals.
	generationSearchBitmapLimit = 8 << 20
	// Appended generations reuse the preceding ranges at their original
	// size. Keep the first sealed runs from consuming the whole allowance.
	packedSearchBitmapLimit = 256 << 10

	// Index medium-length windows beginning at a space. The common shorter
	// grams in log prefixes can coexist with a rare suffix in the same range.
	// One 512-byte bitmap per packed range adds at most 1 MiB per generation
	// under the short bitmap allowance (one range per 4 KiB or more).
	searchSpaceWindow = 13
	searchSpaceWords  = 64
)

// A range covers complete lines from its start to the next range's start
// (or the end of the segment). Positions come from the verified block walk.
type searchRange struct {
	seekPoint
	last   Position // Inclusive last key from the verified block walk.
	filter store.RetainedByteGramFilter
	long   *store.LongByteGramFilter
	space  *[searchSpaceWords]uint64
	pages  []rawPage // Complete verified page cache, stored on the first range only.
}

type searchProbes struct {
	short store.RetainedByteGramProbes
	long  []uint64
	space uint16 // Bitmap position plus one. Zero means no such window.
}

func (r *searchRange) mayContain(probes searchProbes, work *store.QueryWork) (bool, error) {
	if r.long != nil && len(probes.long) != 0 {
		if err := work.Charge(uint64(len(probes.long))); err != nil {
			return false, err
		}
		if !r.long.MayContain(probes.long) {
			return false, nil
		}
	}
	if r.space != nil && probes.space != 0 {
		if err := work.Charge(1); err != nil {
			return false, err
		}
		bit := probes.space - 1
		if r.space[bit/64]&(uint64(1)<<(bit%64)) == 0 {
			return false, nil
		}
	}
	if err := work.Charge(probes.short.Count()); err != nil {
		return false, err
	}
	return r.filter.MayContain(probes.short), nil
}

type searchRangeBuilder struct {
	ranges   []searchRange
	target   int
	bytes    int
	tier     store.RetainedByteGramTier
	longLeft int // Complete filters available for the first ranges.
	packed   bool
	prefixes [128]searchPrefix
	chunks   [512][searchChunkSize]byte
}

type searchPrefix struct {
	data [32]byte
	size uint8
}

// Each cached chunk includes the overlap needed to cover every short
// gram. Exact equality is required before skipping any windows.
const searchChunkSize = 32
const searchChunkOverlap = 8

var searchPrefixSeed = maphash.MakeSeed()

func newSearchRangeBuilder(info checkpoint.BlockInfo, budget int) searchRangeBuilder {
	packed := info.PackedRows != 0
	if packed {
		budget = min(budget, packedSearchBitmapLimit)
	}
	tier := store.RetainedByteGramsThroughSix
	limit := budget / tier.BitmapBytes()
	if limit == 0 || info.DecodedSize <= searchRangeBytes {
		return searchRangeBuilder{}
	}
	// Prefer longer short-filter windows when their backing allows ranges
	// within twice the target size.
	for candidate := store.RetainedByteGramsThroughNine; candidate > tier; candidate-- {
		fit := budget / candidate.BitmapBytes()
		if info.DecodedSize <= 2*searchRangeBytes*fit {
			tier, limit = candidate, fit
			break
		}
	}
	limit = min(limit, info.Rows)
	target := max(searchRangeBytes, (info.DecodedSize+limit-1)/limit)
	return searchRangeBuilder{
		ranges:   make([]searchRange, 0, (info.DecodedSize+target-1)/target),
		target:   target,
		tier:     tier,
		longLeft: 2 * budget / store.LongByteGramFilterBytes,
		packed:   packed,
	}
}

func (b *searchRangeBuilder) add(key Position, pos checkpoint.BlockPosition, line []byte) {
	if b.target == 0 {
		return
	}
	// V2 ranges start at restart boundaries. V3 compacts many more raw
	// bytes per restart, so an interior position keeps pruning selective.
	_, skip := pos.Coordinates()
	if len(b.ranges) == 0 || ((b.packed || skip == 0) && b.bytes >= b.target && len(b.ranges) < cap(b.ranges)) {
		b.ranges = b.ranges[:len(b.ranges)+1]
		r := &b.ranges[len(b.ranges)-1]
		*r = searchRange{
			seekPoint: seekPoint{key: key, position: pos},
			filter:    store.NewRetainedByteGramFilter(b.tier),
		}
		if b.longLeft > 0 {
			r.long = new(store.LongByteGramFilter)
			b.longLeft--
		}
		if b.packed {
			r.space = new([searchSpaceWords]uint64)
		}
		b.bytes = 0
		clear(b.prefixes[:])
		clear(b.chunks[:])
	}
	r := &b.ranges[len(b.ranges)-1]
	r.last = key
	b.addShortGrams(&r.filter, line)
	r.long.AddLine(line)
	if r.space != nil {
		for i := range len(line) - searchSpaceWindow + 1 {
			if line[i] == ' ' {
				bit := maphash.Bytes(searchPrefixSeed, line[i:i+searchSpaceWindow]) % (64 * searchSpaceWords)
				r.space[bit/64] |= uint64(1) << (bit % 64)
			}
		}
	}
	b.bytes += len(line)
}

// Skip short grams that were already added for an identical prefix in this
// range. Copy the prefix because the block reader reuses its line buffer.
// Eight bytes of overlap retain windows crossing into the new suffix.
func (b *searchRangeBuilder) addShortGrams(filter *store.RetainedByteGramFilter, line []byte) {
	const overlap = 8
	if len(line) <= overlap {
		filter.AddLine(line)
		return
	}
	slot := &b.prefixes[maphash.Bytes(searchPrefixSeed, line[:overlap])%uint64(len(b.prefixes))]
	prefix := line[:min(len(line), len(slot.data))]
	common := 0
	for common < min(len(prefix), int(slot.size)) && prefix[common] == slot.data[common] {
		common++
	}
	if common == len(line) {
		return
	}
	if common != len(prefix) {
		copy(slot.data[:], prefix)
		slot.size = uint8(len(prefix))
	}
	b.addShortChunks(filter, line[max(0, common-overlap):])
}

// Batch adjacent misses in one call so only cache hits break the
// filter's window scan. Overlapping the chunks also covers the windows
// that straddle a skipped chunk and the unprocessed tail.
func (b *searchRangeBuilder) addShortChunks(filter *store.RetainedByteGramFilter, line []byte) {
	const stride = searchChunkSize - searchChunkOverlap
	pending := 0
	for i := 0; i+searchChunkSize <= len(line); i += stride {
		chunk := [searchChunkSize]byte(line[i:])
		slot := &b.chunks[maphash.Bytes(searchPrefixSeed, chunk[:])%uint64(len(b.chunks))]
		if *slot == chunk && chunk != ([searchChunkSize]byte{}) {
			if pending < i {
				filter.AddLine(line[pending : i+searchChunkOverlap])
			}
			pending = i + stride
		} else {
			*slot = chunk
		}
	}
	filter.AddLine(line[pending:])
}

// selectRange tests ranges before the decoder reads a header or a dictionary
// restart. When the initial seek is inside a possible range it keeps that seek.
func (c *cursor) selectRange(ctx context.Context, end time.Time, probes searchProbes, work *store.QueryWork) (bool, error) {
	ranges := c.source.seg.search
	i := c.nextRange
	var candidate *searchRange
	for ; i < len(ranges); i++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
		r := &ranges[i]
		if !r.key.Time.Before(end) {
			break
		}
		mayContain, err := r.mayContain(probes, work)
		if err != nil {
			return false, err
		}
		if mayContain {
			candidate = r
			break
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
	}
	if i != c.nextRange {
		// A negative summary may eliminate every read from this segment.
		// Check its captured identity even when the decoder has no more I/O.
		if err := c.source.seg.checkIdentity(c.source.dir); err != nil {
			return false, err
		}
		if candidate != nil {
			c.decoder = c.source.seg.block.Cursor(&c.source, candidate.position)
		}
	}
	c.nextRange = i + 1
	return candidate != nil, nil
}

type rawPageSource struct {
	seg   *segment
	pages []rawPage
}

type rawPageProbes struct {
	literal string
	ranges  searchProbes
	grams   [rawIndexMaxProbes]uint64
	count   int
}

func (p *rawPageProbes) prepareRanges(work *store.QueryWork) error {
	if p.ranges.short.Count() != 0 {
		return nil
	}
	count := store.RetainedByteGramProbeCount(p.literal)
	last := len(p.literal) - searchSpaceWindow
	spaceWork := 0
	if last >= 0 && len(p.literal) < store.LongByteGramSize {
		spaceWork = last + 1
	}
	if err := work.Charge(uint64(count+spaceWork), store.LongByteGramPreparationWork(p.literal)); err != nil {
		return err
	}
	// Probe the last complete space-prefixed window. It is more likely
	// to reach a distinguishing suffix after a common log prefix.
	if spaceWork != 0 {
		for i := last; i >= 0; i-- {
			if p.literal[i] == ' ' {
				if err := work.Charge(searchSpaceWindow); err != nil {
					return err
				}
				hash := maphash.String(searchPrefixSeed, p.literal[i:i+searchSpaceWindow])
				p.ranges.space = uint16(hash%(64*searchSpaceWords)) + 1
				break
			}
		}
	}
	p.ranges.short = store.PrepareRetainedByteGramProbes(make([]uint64, count), p.literal)
	p.ranges.long = store.AppendLongByteGramProbes(make([]uint64, 0, store.LongByteGramProbeCount(p.literal)), p.literal)
	return nil
}

func (p *rawPageProbes) rejectUncached(ctx context.Context, dir *os.File, s *segment, lower Position, strict bool,
	end time.Time, work *store.QueryWork,
) (bool, error) {
	if s.remote != nil {
		return false, nil
	}
	if len(s.search) != 0 {
		if p.literal != "" {
			if err := p.prepareRanges(work); err != nil {
				return false, err
			}
		}
		possible, err := s.rawRangesMayContain(ctx, lower, strict, end, p.ranges, work)
		if err != nil || possible {
			return false, err
		}
		return true, s.checkIdentity(dir)
	}
	if p.literal == "" || s.rawIndex == nil {
		return false, nil
	}
	if p.count == 0 {
		p.grams, p.count = archiveGrams(p.literal)
		if err := work.Charge(uint64(p.count)); err != nil {
			return false, err
		}
		// Try the final window first. Shared prefixes may end in a
		// distinguishing suffix.
		slices.Reverse(p.grams[:p.count])
	}
	possible, err := s.rawIndexMayContain(dir, p.grams[:p.count], work)
	return !possible, err
}

func (p rawPageSource) precedes(next rawPageSource) bool {
	last := p.pages[len(p.pages)-1].hi
	first := next.pages[0]
	return last.less(Position{first.lo, first.ordinal})
}

// Keep only a row locator and the remaining posting mask for each run.
// The ordered merge reconstructs the original only when a candidate reaches
// the front, sharing one decoded page across all heads.
type rawPageCursor struct {
	source  rawPageSource
	next    int
	page    *rawPage
	mask    uint32
	rangeID int
	record  int
	key     Position
}

func (c *rawPageCursor) advance(ctx context.Context, lower Position, strict bool, end time.Time,
	probes searchProbes, signature uint64, work *store.QueryWork,
) (bool, error) {
	pages := c.source.pages
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for c.mask == 0 {
		if c.next == len(pages) {
			return false, nil
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
		p := &pages[c.next]
		if probes.short.Count() != 0 && p.rangeID != c.rangeID {
			c.rangeID = p.rangeID
			possible, err := c.source.seg.search[p.rangeID].mayContain(probes, work)
			if err != nil {
				return false, err
			}
			if !possible {
				c.next = min(len(pages), c.next+p.rangePages)
				continue
			}
		}
		c.next++
		mask, err := p.candidateMask(lower, strict, end, signature, work)
		if err != nil {
			return false, err
		}
		c.page, c.mask = p, mask
	}
	if err := work.Charge(1); err != nil {
		return false, err
	}
	c.record = bits.TrailingZeros32(c.mask)
	c.mask &= c.mask - 1
	c.key = c.page.records().key(c.record)
	return true, nil
}

func (p *rawPage) candidateMask(lower Position, strict bool, end time.Time, signature uint64, work *store.QueryWork) (uint32, error) {
	mask := rawPageRowMask(p.rows)
	if signature != 0 {
		if err := work.Charge(uint64(bits.OnesCount64(signature))); err != nil {
			return 0, err
		}
		mask = p.postings.candidates(mask, signature)
		if mask == 0 {
			return 0, nil
		}
	}
	window, err := p.records().bounds(lower, strict, end, work)
	return mask & window, err
}

type rawPageMergeScratch struct {
	rawPageScratch
	page  *rawPage
	lines []byte
}

func (s *rawPageMergeScratch) line(c *rawPageCursor, work *store.QueryWork) ([]byte, error) {
	p := c.page
	records := p.records()
	if p != s.page {
		lines := p.data[:len(p.data)-len(records.data)]
		if len(lines) != p.size {
			if err := work.Charge(uint64((len(lines) + p.size + 15) / 16)); err != nil {
				return nil, err
			}
			var err error
			lines, err = s.decode(lines, p.size)
			if err != nil {
				return nil, segmentError(c.source.seg.name, err)
			}
		}
		s.page, s.lines = p, lines
	}
	line := records.line(s.lines, c.record)
	return line, work.Charge(uint64(len(line)))
}

// Only negative summaries with complete coverage can stand in for missing
// pages. Select the intersecting ranges by their complete keys before probing.
func (s *segment) rawRangesMayContain(ctx context.Context, lower Position, strict bool, end time.Time,
	probes searchProbes, work *store.QueryWork,
) (bool, error) {
	if err := work.Charge(uint64(bits.Len(uint(len(s.search))))); err != nil {
		return false, err
	}
	first := s.firstSearchRange(lower, strict)
	for i := first; i < len(s.search) && s.search[i].key.Time.Before(end); i++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
		if probes.short.Count() == 0 {
			return true, nil
		}
		possible, err := s.search[i].mayContain(probes, work)
		if err != nil || possible {
			return possible, err
		}
	}
	return false, nil
}

func (s *segment) firstSearchRange(lower Position, strict bool) int {
	return sort.Search(len(s.search), func(i int) bool {
		last := s.search[i].last
		return lower.less(last) || !strict && !last.less(lower)
	})
}

// Strip only negative ranges at the edges of a selected page slice. Interior
// gaps remain in the slice so the page scanner can use its existing jumps.
func (p *rawPageSource) trimNegativeRanges(ctx context.Context, probes searchProbes, work *store.QueryWork) error {
	lo, hi := 0, len(p.pages)
	for lo < hi {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		r := &p.seg.search[p.pages[lo].rangeID]
		possible, err := r.mayContain(probes, work)
		if err != nil {
			return err
		}
		if possible {
			break
		}
		lo = min(hi, lo+p.pages[lo].rangePages)
	}
	for lo < hi && p.pages[lo].rangeID != p.pages[hi-1].rangeID {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		id := p.pages[hi-1].rangeID
		possible, err := p.seg.search[id].mayContain(probes, work)
		if err != nil {
			return err
		}
		if possible {
			break
		}
		if err := work.Charge(uint64(bits.Len(uint(hi - lo)))); err != nil {
			return err
		}
		hi = lo + sort.Search(hi-lo, func(i int) bool { return p.pages[lo+i].rangeID == id })
	}
	p.pages = p.pages[lo:hi]
	return nil
}

// Refine an edge with the row directory and postings, without inflating
// a page. After the bounded probe use the remaining outer page key.
func (p *rawPageSource) candidateEdge(ctx context.Context, lower Position, strict bool, end time.Time,
	signature uint64, reverse bool, work *store.QueryWork,
) (Position, error) {
	for range rawWindowPages {
		if len(p.pages) == 0 {
			return Position{}, nil
		}
		if err := ctx.Err(); err != nil {
			return Position{}, err
		}
		if err := work.Charge(1); err != nil {
			return Position{}, err
		}
		at := 0
		if reverse {
			at = len(p.pages) - 1
		}
		page := &p.pages[at]
		mask, err := page.candidateMask(lower, strict, end, signature, work)
		if err != nil {
			return Position{}, err
		}
		if mask != 0 {
			if reverse {
				return page.records().key(bits.Len32(mask) - 1), nil
			}
			return page.records().key(bits.TrailingZeros32(mask)), nil
		}
		if reverse {
			p.pages = p.pages[:at]
		} else {
			p.pages = p.pages[1:]
		}
	}
	if len(p.pages) == 0 {
		return Position{}, nil
	}
	if reverse {
		return p.pages[len(p.pages)-1].hi, nil
	}
	return Position{p.pages[0].lo, p.pages[0].ordinal}, nil
}

// Verify complete coverage before visiting any rows. Unfiltered windows
// have a fixed page cap, so overlapping segments can use a bounded merge.
func (g *generation) selectRawPages(ctx context.Context, lower Position, strict bool, end time.Time,
	literal string, work *store.QueryWork, sources []rawPageSource,
) (n int, covered, overlaps bool, err error) {
	if g.info.ArchiveCount == 0 {
		trace.Log(ctx, "query.raw-page", "no archive")
		return 0, false, false, nil
	}
	if literal != "" && len(literal) < rawIndexWindow {
		trace.Log(ctx, "query.raw-page", "short literal")
		return 0, false, false, nil
	}
	remaining := math.MaxInt
	if literal == "" {
		remaining = rawWindowPages
	}
	probes := rawPageProbes{literal: literal}
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return 0, true, false, err
		}
		if err := work.Charge(1); err != nil {
			return 0, true, false, err
		}
		s := &g.segments[i]
		if s.hi.Before(lower.Time) || !s.lo.Before(end) {
			continue
		}
		if len(s.search) == 0 || len(s.search[0].pages) == 0 {
			rejected, err := probes.rejectUncached(ctx, g.dir, s, lower, strict, end, work)
			if err != nil {
				return 0, true, false, err
			}
			if rejected {
				continue
			}
			trace.Log(ctx, "query.raw-page", "incomplete coverage")
			return 0, false, false, nil
		}
		pages, wide, err := rawPagesInRange(s.search[0].pages, lower, strict, end, remaining, work)
		if err != nil {
			return 0, true, false, err
		}
		if wide {
			trace.Log(ctx, "query.raw-page", "wide window")
			return 0, false, false, nil
		}
		if len(pages) == 0 {
			if err := s.checkIdentity(g.dir); err != nil {
				return 0, true, false, err
			}
			continue
		}
		if n == len(sources) {
			return 0, false, false, nil
		}
		remaining -= len(pages)
		sources[n] = rawPageSource{s, pages}
		overlaps = overlaps || n != 0 && !sources[n-1].precedes(sources[n])
		n++
	}
	if overlaps && literal != "" {
		if err := probes.prepareRanges(work); err != nil {
			return 0, true, false, err
		}
		if err := work.Charge(uint64(min(rawIndexMaxProbes, len(literal)-rawIndexWindow+1))); err != nil {
			return 0, true, false, err
		}
		signature := rawPageQueryGrams(literal)
		kept := 0
		var previous Position
		for _, source := range sources[:n] {
			if err := source.trimNegativeRanges(ctx, probes.ranges, work); err != nil {
				return 0, true, false, err
			}
			first, err := source.candidateEdge(ctx, lower, strict, end, signature, false, work)
			if err != nil {
				return 0, true, false, err
			}
			last, err := source.candidateEdge(ctx, lower, strict, end, signature, true, work)
			if err != nil {
				return 0, true, false, err
			}
			if len(source.pages) == 0 {
				if err := source.seg.checkIdentity(g.dir); err != nil {
					return 0, true, false, err
				}
				continue
			}
			if kept != 0 && !previous.less(first) {
				trace.Log(ctx, "query.raw-page", "overlapping candidates")
				return 0, false, false, nil
			}
			previous = last
			sources[kept] = source
			kept++
		}
		n, overlaps = kept, false
	}
	if n == 0 {
		trace.Log(ctx, "query.raw-page", "outside archive")
	} else {
		trace.Log(ctx, "query.raw-page", "covered")
	}
	return n, true, overlaps, ctx.Err()
}
