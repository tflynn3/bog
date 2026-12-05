package history

import (
	"context"
	"hash/maphash"
	"math"
	"math/bits"
	"runtime/trace"
	"sort"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

const (
	searchRangeBytes = 64 << 10
	// The short bitmap allowance determines the range layout.
	generationSearchBitmapLimit = 4 << 20
)

// A range covers complete lines from its start to the next range's start
// (or the end of the segment). Positions come from the verified block walk.
type searchRange struct {
	seekPoint
	last   Position // Inclusive key from the verified walk.
	filter store.RetainedByteGramFilter
	long   *store.LongByteGramFilter
	pages  []rawPage // Complete verified page cache, stored on the first range only.
}

type searchProbes struct {
	short store.RetainedByteGramProbes
	long  []uint64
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
		packed:   info.PackedRows != 0,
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
		b.bytes = 0
		clear(b.prefixes[:])
		clear(b.chunks[:])
	}
	r := &b.ranges[len(b.ranges)-1]
	r.last = key
	b.addShortGrams(&r.filter, line)
	r.long.AddLine(line)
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

// rawRangesMayMatch seeks past ranges ending below the lower bound. A
// positive still needs exact matching against the original lines.
func rawRangesMayMatch(ctx context.Context, ranges []searchRange, lower Position, strict bool, end time.Time,
	probes searchProbes, work *store.QueryWork,
) (bool, error) {
	if err := work.Charge(uint64(bits.Len(uint(len(ranges))))); err != nil {
		return false, err
	}
	first := sort.Search(len(ranges), func(i int) bool {
		if strict {
			return lower.less(ranges[i].last)
		}
		return !ranges[i].last.less(lower)
	})
	for i := first; i < len(ranges) && ranges[i].key.Time.Before(end); i++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
		ok, err := ranges[i].mayContain(probes, work)
		if ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

type rawPagePruning struct {
	probes    searchProbes
	grams     [rawIndexMaxProbes]uint64
	gramCount int
}

// A segment without cached pages can still be ruled out before decoding.
// An unavailable summary conservatively requires the original scan.
func (p *rawPagePruning) mayMatch(ctx context.Context, g *generation, s *segment, lower Position, strict bool,
	end time.Time, literal string, work *store.QueryWork,
) (bool, error) {
	if len(s.search) != 0 {
		if literal != "" && p.probes.short.Count() == 0 {
			count := store.RetainedByteGramProbeCount(literal)
			if err := work.Charge(uint64(count), store.LongByteGramPreparationWork(literal)); err != nil {
				return false, err
			}
			p.probes.short = store.PrepareRetainedByteGramProbes(make([]uint64, count), literal)
			p.probes.long = store.AppendLongByteGramProbes(nil, literal)
		}
		ok, err := rawRangesMayMatch(ctx, s.search, lower, strict, end, p.probes, work)
		if err != nil || ok {
			return ok, err
		}
		return false, s.checkIdentity(g.dir)
	}
	if s.rawIndex == nil || literal == "" {
		return true, nil
	}
	if p.gramCount == 0 {
		if err := work.Charge(uint64(min(rawIndexMaxProbes, len(literal)-rawIndexWindow+1))); err != nil {
			return false, err
		}
		p.grams, p.gramCount = archiveGrams(literal)
	}
	return s.rawIndexMayContain(g.dir, p.grams[:p.gramCount], work)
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
	var pruning rawPagePruning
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
			ok, err := pruning.mayMatch(ctx, g, s, lower, strict, end, literal, work)
			if err != nil {
				return 0, true, false, err
			}
			if !ok {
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
		if n > 0 {
			previous := sources[n-1].pages
			if !previous[len(previous)-1].hi.less(Position{pages[0].lo, pages[0].ordinal}) {
				if literal != "" {
					trace.Log(ctx, "query.raw-page", "overlapping pages")
					return 0, false, false, nil
				}
				overlaps = true
			}
		}
		remaining -= len(pages)
		sources[n] = rawPageSource{s, pages}
		n++
	}
	if n == 0 {
		trace.Log(ctx, "query.raw-page", "outside archive")
	} else {
		trace.Log(ctx, "query.raw-page", "covered")
	}
	return n, true, overlaps, ctx.Err()
}
