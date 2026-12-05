package history

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"math/bits"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"

	"github.com/klauspost/compress/zstd"
)

const (
	rawPageRows  = 32 // One row per bit of a uint32 posting.
	rawPageBytes = 16 << 10
	// Charge up to 16 MiB of pages against the 4 MiB short bitmap
	// allowance, including reused ranges in an append-only generation.
	rawPageBudgetFactor = 4
	// A wide unfiltered scan benefits from the original packed stream.
	rawWindowPages = 8
)

type rawPage struct {
	lo         time.Time
	hi         Position
	ordinal    uint64
	data       []byte
	postings   *rawPagePostings
	size       int // Decoded size of the original lines.
	rows       int
	rangeID    int
	rangePages int // Remaining pages in the enclosing search range.
	short      bool
}

// Each hash bucket has a bitmap of rows containing a nine-byte gram in
// that bucket. Intersect only the requested buckets before inflating a
// page. Hash collisions admit candidates for exact verification.
type rawPagePostings struct {
	buckets [64]uint32
	dense   uint32
}

func (p *rawPagePostings) add(row int, grams uint64) {
	bit := uint32(1) << row
	// Long log lines often occupy most of the buckets. Record the smaller
	// set and use one page-local mask to recover the original postings.
	if bits.OnesCount64(grams) > len(p.buckets)/2 {
		p.dense |= bit
		grams = ^grams
	}
	for grams != 0 {
		p.buckets[bits.TrailingZeros64(grams)] |= bit
		grams &= grams - 1
	}
}

func (p *rawPagePostings) candidates(mask uint32, grams uint64) uint32 {
	for grams != 0 && mask != 0 {
		mask &= p.buckets[bits.TrailingZeros64(grams)] ^ p.dense
		grams &= grams - 1
	}
	return mask
}

// Keep small independently readable pages from the verified block walk.
// Originals stay plain while the page allowance permits. Under pressure,
// compress originals while keeping the row directories directly seekable.
type rawPageBuilder struct {
	pages     []rawPage
	keys      [rawPageRows]Position
	ends      [rawPageRows]uint16
	postings  rawPagePostings
	short     bool
	n         int
	rangeID   int
	left      int
	compacted int
	encoder   *zstd.Encoder
	plain     []byte
	encoded   []byte
}

func (b *rawPageBuilder) add(rangeID int, key Position, line []byte) error {
	if b.left == 0 {
		return nil
	}
	rowBytes := len(line) + rawPageRecordBytes
	if rowBytes > rawPageBytes {
		b.pages, b.left = nil, 0
		return nil
	}
	if b.n != 0 && (b.n == rawPageRows || len(b.plain)+b.n*rawPageRecordBytes+rowBytes > rawPageBytes || rangeID != b.rangeID) {
		if err := b.flush(); err != nil || b.left == 0 {
			return err
		}
	}
	if b.plain == nil {
		b.plain = make([]byte, 0, rawPageBytes)
	}
	b.plain = append(b.plain, line...)
	b.addRecord(key)
	b.postings.add(b.n, rawRowGrams(line))
	b.n++
	b.rangeID = rangeID
	return nil
}

func rawRowGrams(line []byte) uint64 {
	if len(line) < rawIndexWindow {
		return 0
	}
	hash := rawWindow(line)
	signature := uint64(1) << rawWindowBit(hash, 8)
	for i, c := range line[rawIndexWindow:] {
		hash = hash*rawIndexFactor + uint64(c) - rawIndexOutgoing*uint64(line[i])
		signature |= uint64(1) << rawWindowBit(hash, 8)
	}
	return signature
}

func rawPageQueryGrams(literal string) uint64 {
	grams, count := archiveGrams(literal)
	var signature uint64
	for _, hash := range grams[:count] {
		signature |= uint64(1) << rawWindowBit(hash, 8)
	}
	return signature
}

func (b *rawPageBuilder) flush() error {
	if b.left == 0 || b.n == 0 {
		return nil
	}
	width := rawPageRecordBytes
	if b.short {
		width = rawPageShortRecordBytes
	}
	lines := b.plain
	directoryBytes := b.n * width
	plainCost := rawPageCost(len(lines) + directoryBytes)
	if err := b.makeRoom(plainCost + 1); err != nil {
		return err
	}
	if plainCost >= b.left {
		var err error
		lines, err = b.compress(lines)
		if err != nil {
			return err
		}
	}
	size := len(lines) + directoryBytes
	cost := rawPageCost(size)
	if b.left <= cost {
		b.pages, b.left = nil, 0
		return nil
	}
	data := append(make([]byte, 0, size), lines...)
	data = b.appendRecords(data)
	postings := b.postings
	b.pages = append(b.pages, rawPage{lo: b.keys[0].Time, hi: b.keys[b.n-1], ordinal: b.keys[0].Ordinal, rows: b.n,
		size: len(b.plain), rangeID: b.rangeID, data: data, postings: &postings, short: b.short})
	b.left -= cost
	b.plain = b.plain[:0]
	b.postings = rawPagePostings{}
	b.n = 0
	return nil
}

func rawPageCost(dataBytes int) int {
	// Include metadata and spare slice capacity, postings and rounding.
	return 256 + dataBytes + dataBytes/8 + 4*(1+len(rawPagePostings{}.buckets))
}

// This is the cost even if every line compresses to zero bytes and all
// positions fit the short directory. Range boundaries can only add pages.
func rawPageMinimumBytes(rows int) int {
	n := rows / rawPageRows * rawPageCost(rawPageRows*rawPageShortRecordBytes)
	if last := rows % rawPageRows; last != 0 {
		n += rawPageCost(last * rawPageShortRecordBytes)
	}
	return n
}

func (b *rawPageBuilder) compress(lines []byte) ([]byte, error) {
	if b.encoder == nil {
		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(rawPageBytes),
			zstd.WithLowerEncoderMem(true), zstd.WithEncoderCRC(false), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return nil, err
		}
		b.encoder = encoder
	}
	b.encoded = b.encoder.EncodeAll(lines, b.encoded[:0])
	if len(b.encoded) < len(lines) {
		return b.encoded, nil
	}
	return lines, nil
}

func (b *rawPageBuilder) makeRoom(need int) error {
	for b.left < need && b.compacted < len(b.pages) {
		p := &b.pages[b.compacted]
		b.compacted++
		records := p.records()
		lines := p.data[:len(p.data)-len(records.data)]
		if len(lines) != p.size {
			continue
		}
		encoded, err := b.compress(lines)
		if err != nil {
			return err
		}
		if len(encoded) < len(lines) {
			size := len(encoded) + len(records.data)
			b.left += rawPageCost(len(p.data)) - rawPageCost(size)
			p.data = append(append(make([]byte, 0, size), encoded...), records.data...)
		}
	}
	return nil
}

func (b *rawPageBuilder) finish(ranges []searchRange, budget int) error {
	if err := b.flush(); err != nil || len(b.pages) == 0 {
		return err
	}
	// An append-only successor accounts for reused short bitmap backing.
	// Limit page backing by the same actual allocation so repeated
	// publications cannot accumulate uncharged pages.
	allowance := 0
	for i := range ranges {
		allowance += rawPageBudgetFactor * ranges[i].filter.BitmapBytes()
	}
	if err := b.makeRoom(budget - allowance); err != nil {
		return err
	}
	if budget-b.left <= allowance {
		next := len(b.pages)
		for i := next - 1; i >= 0; i-- {
			if i+1 < len(b.pages) && b.pages[i].rangeID != b.pages[i+1].rangeID {
				next = i + 1
			}
			b.pages[i].rangePages = next - i
		}
		ranges[0].pages = b.pages
	}
	return nil
}

type rawPageScratch struct {
	decoder *zstd.Decoder
	plain   []byte
}

var rawPageDecoders = make(chan rawPageScratch, 1)

func (s *rawPageScratch) decode(lines []byte, size int) ([]byte, error) {
	if s.decoder == nil {
		select {
		case *s = <-rawPageDecoders:
		default:
			decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxMemory(rawPageBytes), zstd.WithDecodeAllCapLimit(true))
			if err != nil {
				return nil, err
			}
			s.decoder, s.plain = decoder, make([]byte, 0, rawPageBytes)
		}
	}
	data, err := s.decoder.DecodeAll(lines, s.plain[:0])
	if err == nil && len(data) != size {
		err = errors.New("invalid raw search page size")
	}
	return data, err
}

func (s *rawPageScratch) release() {
	if s.decoder == nil {
		return
	}
	select {
	case rawPageDecoders <- *s:
	default:
		s.decoder.Close()
	}
	*s = rawPageScratch{}
}

func (g *generation) tryRawPages(ctx context.Context, lower Position, strict bool, end time.Time,
	literal string, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) (bool, error) {
	var sources [residentArchiveBlocks]rawPageSource
	region := trace.StartRegion(ctx, "query.raw-page-select")
	n, used, overlaps, err := g.selectRawPages(ctx, lower, strict, end, literal, work, sources[:])
	region.End()
	if !used && err == nil {
		return g.tryResidentRawScan(ctx, lower, strict, end, literal, work, visit)
	}
	if err != nil || n == 0 {
		return used, err
	}
	var scratch rawPageScratch
	defer scratch.release()
	if overlaps {
		defer trace.StartRegion(ctx, "query.raw-page-merge").End()
		return true, g.mergeRawPageWindow(ctx, sources[:n], &scratch, lower, strict, end, work, visit)
	}
	var probes searchProbes
	var signature uint64
	if literal != "" {
		count := store.RetainedByteGramProbeCount(literal)
		ngrams := min(rawIndexMaxProbes, len(literal)-rawIndexWindow+1)
		if err := work.Charge(uint64(count+ngrams), store.LongByteGramPreparationWork(literal)); err != nil {
			return true, err
		}
		probes.short = store.PrepareRetainedByteGramProbes(make([]uint64, count), literal)
		probes.long = store.AppendLongByteGramProbes(make([]uint64, 0, store.LongByteGramProbeCount(literal)), literal)
		signature = rawPageQueryGrams(literal)
	}
	needle := []byte(literal)
	for _, source := range sources[:n] {
		if err := source.seg.checkIdentity(g.dir); err != nil {
			return true, err
		}
		if err := scanRawPages(ctx, source.seg, source.pages, &scratch, lower, strict, end, needle, probes, signature, work, visit); err != nil {
			return true, err
		}
	}
	return true, ctx.Err()
}

type rawMatch struct {
	cursor  cursor
	line    string
	matched bool
}

type rawMatches []*rawMatch

func (m rawMatches) Len() int           { return len(m) }
func (m rawMatches) Less(i, j int) bool { return m[i].cursor.key.less(m[j].cursor.key) }
func (m rawMatches) Swap(i, j int)      { m[i], m[j] = m[j], m[i] }
func (m *rawMatches) Push(x any)        { *m = append(*m, x.(*rawMatch)) }
func (m *rawMatches) Pop() any {
	i := len(*m) - 1
	match := (*m)[i]
	(*m)[i] = nil
	*m = (*m)[:i]
	return match
}

// When local archive runs overlap in time, merge their exact matches.
// Advancing one run at a time avoids comparing every nonmatch with the
// heads of other runs. Keep the general scan for remote, unbounded, and
// legacy inputs and for wide scans whose first page may be dense.
func (g *generation) tryResidentRawScan(ctx context.Context, lower Position, strict bool, end time.Time,
	literal string, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) (bool, error) {
	if g.info.ArchiveCount == 0 || g.boundedArchiveScan() ||
		len(literal) < rawIndexWindow && end.Sub(lower.Time) > time.Millisecond {
		return false, nil
	}
	var runs [residentArchiveBlocks]*segment
	n := 0
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if err := work.Charge(1); err != nil {
			return true, err
		}
		s := &g.segments[i]
		if s.hi.Before(lower.Time) || !s.lo.Before(end) {
			continue
		}
		// Staging one matching line per run adds at most 512 KiB to
		// the regular archive workspace in the page scan reservation.
		if s.remote != nil || s.archiveRows == 0 || s.maxLineBytes > readPageSize || n == len(runs) {
			return false, nil
		}
		runs[n] = s
		n++
	}
	if n == 0 {
		return true, ctx.Err()
	}
	defer trace.StartRegion(ctx, "query.raw-match-merge").End()
	grams, gramCount := archiveGrams(literal)
	needle := []byte(literal)
	var probes searchProbes
	probeCount := uint64(store.RetainedByteGramProbeCount(literal))
	longWork := store.LongByteGramPreparationWork(literal)
	var line []byte
	var scratch *checkpoint.BlockScratch
	defer func() {
		if scratch != nil {
			scratch.Work = nil
			select {
			case scanBlockScratch <- scratch:
			default:
			}
		}
	}()
	var heads rawMatches
	for _, s := range runs[:n] {
		if len(s.search) == 0 {
			possible, err := s.rawIndexMayContain(g.dir, grams[:gramCount], work)
			if err != nil {
				return true, err
			}
			if !possible {
				continue
			}
		}
		if scratch == nil && s.block.Info.DictionaryRows != 0 {
			select {
			case scratch = <-scanBlockScratch:
			default:
				scratch = new(checkpoint.BlockScratch)
			}
			scratch.Work = work
		}
		m := new(rawMatch)
		if err := m.cursor.start(ctx, s, g.dir, lower, strict, end, literal, &probes, probeCount, longWork, work, scratch, nil); err != nil {
			return true, err
		}
		if m.cursor.ready {
			heads = append(heads, m)
		}
	}
	if err := work.Charge(uint64(len(heads)) * 2); err != nil {
		return true, err
	}
	heap.Init(&heads)
	for len(heads) != 0 {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		m := heads[0]
		if m.matched {
			key := m.cursor.key
			if err := visit(checkpoint.BlockRow{Row: store.Row{TS: key.Time, Line: m.line}, Ordinal: key.Ordinal}); err != nil {
				return true, err
			}
			m.line, m.matched = "", false
			if err := m.cursor.advance(ctx, end, probes, work, scratch); err != nil {
				return true, err
			}
		} else {
			at := m.cursor.key
			if err := m.find(ctx, end, needle, probes, work, scratch, &line); err != nil {
				return true, err
			}
			if m.matched && m.cursor.key == at {
				continue // Its exact key is already the minimum.
			}
		}
		// Until verified, a head identifies the earliest possible result
		// from its run. Reorder it after either searching or consuming it.
		if err := work.Charge(2 * uint64(bits.Len(uint(len(heads)-1)))); err != nil {
			return true, err
		}
		if m.cursor.ready {
			heap.Fix(&heads, 0)
		} else {
			heap.Pop(&heads)
		}
	}
	return true, ctx.Err()
}

func (m *rawMatch) find(ctx context.Context, end time.Time, needle []byte, probes searchProbes,
	work *store.QueryWork, scratch *checkpoint.BlockScratch, backing *[]byte,
) (err error) {
	c := &m.cursor
	// Only one descriptor is held while looking for a match. Each later
	// visit rechecks the identity of the captured immutable file.
	f, err := c.source.seg.openCaptured(c.source.dir)
	if err != nil {
		return err
	}
	c.source.pinned = f
	defer func() {
		c.source.pinned = nil
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	for c.ready {
		if err := work.Charge(uint64(c.lineLen)); err != nil {
			return err
		}
		if cap(*backing) < c.lineLen {
			*backing = make([]byte, c.lineLen)
		}
		line := (*backing)[:c.lineLen]
		if err := c.decoder.ReadLine(line); err != nil {
			return segmentError(c.source.seg.name, err)
		}
		if bytes.Contains(line, needle) {
			m.line, m.matched = string(line), true
			return nil
		}
		if err := c.advance(ctx, end, probes, work, scratch); err != nil {
			return err
		}
	}
	return nil
}

func (g *generation) mergeRawPageWindow(ctx context.Context, sources []rawPageSource, scratch *rawPageScratch,
	lower Position, strict bool, end time.Time, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) error {
	// Selection limits this unfiltered window to rawWindowPages. Collect only
	// matching rows and finish checking each contributing segment first.
	type run struct{ at, end int }
	var backing [rawWindowPages]run
	runs := backing[:0]
	var rows []checkpoint.BlockRow
	for _, source := range sources {
		if err := source.seg.checkIdentity(g.dir); err != nil {
			return err
		}
		first := len(rows)
		if err := scanRawPages(ctx, source.seg, source.pages, scratch, lower, strict, end,
			nil, searchProbes{}, 0, work, func(row checkpoint.BlockRow) error {
				rows = append(rows, row)
				return nil
			}); err != nil {
			return err
		}
		if len(rows) != first {
			runs = append(runs, run{first, len(rows)})
		}
	}

	// Plan the small ordered merge before giving any rows to the caller.
	// A single comparison per pair of live heads keeps work proportional
	// to the actual matches, including windows with no rows in some pages.
	var order [rawWindowPages * rawPageRows]uint16
	for i := range rows {
		if err := work.Charge(uint64(len(runs) - 1)); err != nil {
			return err
		}
		best := 0
		for j := 1; j < len(runs); j++ {
			a, b := rows[runs[j].at], rows[runs[best].at]
			if (Position{a.Row.TS, a.Ordinal}).less(Position{b.Row.TS, b.Ordinal}) {
				best = j
			}
		}
		order[i] = uint16(runs[best].at)
		runs[best].at++
		if runs[best].at == runs[best].end {
			runs[best] = runs[len(runs)-1]
			runs = runs[:len(runs)-1]
		}
	}
	for _, at := range order[:len(rows)] {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(rows[at]); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func scanRawPages(ctx context.Context, seg *segment, pages []rawPage, scratch *rawPageScratch, lower Position, strict bool, end time.Time,
	needle []byte, probes searchProbes, signature uint64, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) error {
	rangeID := -1
	postingWork := uint64(bits.OnesCount64(signature))
	var decoded, visited, candidates int
	if trace.IsEnabled() {
		defer func() { trace.Logf(ctx, "query.raw-scan", "%d %d %d", decoded, visited, candidates) }()
	}
	for i := 0; i < len(pages); {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		p := &pages[i]
		if len(needle) != 0 && rangeID != p.rangeID {
			rangeID = p.rangeID
			possible, err := seg.search[rangeID].mayContain(probes, work)
			if err != nil {
				return err
			}
			if !possible {
				i += p.rangePages
				continue
			}
		}
		i++
		mask := rawPageRowMask(p.rows)
		if len(needle) != 0 {
			if err := work.Charge(postingWork); err != nil {
				return err
			}
			mask = p.postings.candidates(mask, signature)
			if mask == 0 {
				continue
			}
		}
		records := p.records()
		window, err := records.bounds(lower, strict, end, work)
		if err != nil {
			return err
		}
		mask &= window
		if mask == 0 {
			continue
		}
		lines := p.data[:len(p.data)-len(records.data)]
		if len(lines) != p.size {
			if err := work.Charge(uint64((len(lines) + p.size + 15) / 16)); err != nil {
				return err
			}
			lines, err = scratch.decode(lines, p.size)
			if err != nil {
				return segmentError(seg.name, err)
			}
			decoded++
		}
		for mask != 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			j := bits.TrailingZeros32(mask)
			mask &= mask - 1
			line := records.line(lines, j)
			if err := work.Charge(1, uint64(len(line))); err != nil {
				return err
			}
			visited++
			if len(needle) != 0 {
				candidates++
				if !bytes.Contains(line, needle) {
					continue
				}
			}
			key := records.key(j)
			if err := visit(checkpoint.BlockRow{Row: store.Row{TS: key.Time, Line: string(line)}, Ordinal: key.Ordinal}); err != nil {
				return err
			}
		}
	}
	return nil
}
