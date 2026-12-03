package history

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
	"runtime/trace"
	"sort"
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
	data       []byte
	postings   *rawPagePostings
	size       int
	rows       int
	rangeID    int
	rangePages int // Remaining pages in the enclosing search range.
}

// Each hash bucket has a bitmap of rows containing a nine-byte gram in
// that bucket. Intersect only the requested buckets before inflating a
// page. Hash collisions admit candidates for exact verification.
type rawPagePostings [64]uint32

func (p *rawPagePostings) add(row int, grams uint64) {
	for grams != 0 {
		p[bits.TrailingZeros64(grams)] |= uint32(1) << row
		grams &= grams - 1
	}
}

func (p *rawPagePostings) candidates(mask uint32, grams uint64) uint32 {
	for grams != 0 && mask != 0 {
		mask &= p[bits.TrailingZeros64(grams)]
		grams &= grams - 1
	}
	return mask
}

// Long packed restarts optimize storage density. Keep smaller, independently
// decodable pages of verified rows for short seeks in warm archive blocks.
// These pages are derived in memory and belong to the immutable search ranges.
type rawPageBuilder struct {
	pages    []rawPage
	records  [rawPageRows * rawPageRecordBytes]byte
	postings rawPagePostings
	lo       time.Time
	hi       Position
	n        int
	rangeID  int
	left     int
	encoder  *zstd.Encoder
	plain    []byte
	encoded  []byte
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
	if b.n == 0 {
		b.lo = key.Time
		if b.plain == nil {
			b.plain = make([]byte, 0, rawPageBytes)
		}
	}
	b.hi = key
	b.plain = append(b.plain, line...)
	putRawPageRecord(b.records[b.n*rawPageRecordBytes:], key, len(b.plain))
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
	raw := append(b.plain, b.records[:b.n*rawPageRecordBytes]...)
	if b.encoder == nil {
		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(rawPageBytes),
			zstd.WithLowerEncoderMem(true), zstd.WithEncoderCRC(false), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return err
		}
		b.encoder = encoder
	}
	b.encoded = b.encoder.EncodeAll(raw, b.encoded[:0])
	data := raw
	if len(b.encoded) < len(raw) {
		data = b.encoded
	}
	// Include page metadata with spare slice capacity, row postings,
	// and allocation rounding in the per-segment budget.
	cost := 256 + len(data) + len(data)/8 + 4*len(b.postings)
	if cost >= b.left {
		b.pages, b.left = nil, 0
		return nil
	}
	postings := b.postings
	b.pages = append(b.pages, rawPage{lo: b.lo, hi: b.hi, rows: b.n,
		size: len(raw), rangeID: b.rangeID, data: bytes.Clone(data), postings: &postings})
	b.left -= cost
	b.plain = b.plain[:0]
	clear(b.postings[:])
	b.n = 0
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

var rawPageDecoders = make(chan *rawPageScratch, 1)

func (s *rawPageScratch) decode(p *rawPage) ([]byte, error) {
	if p.size == len(p.data) {
		return p.data, nil
	}
	if s.decoder == nil {
		decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(rawPageBytes), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return nil, err
		}
		s.decoder, s.plain = decoder, make([]byte, 0, rawPageBytes)
	}
	data, err := s.decoder.DecodeAll(p.data, s.plain[:0])
	if err == nil && len(data) != p.size {
		err = errors.New("invalid raw search page size")
	}
	return data, err
}

func rawPagesInRange(pages []rawPage, lower Position, strict bool, end time.Time, work *store.QueryWork) ([]rawPage, error) {
	if err := work.Charge(2); err != nil {
		return nil, err
	}
	first := pages[0].lo
	if (first.After(lower.Time) || first.Equal(lower.Time) && lower.Ordinal == 0 && !strict) &&
		pages[len(pages)-1].hi.Time.Before(end) {
		return pages, nil
	}
	if err := work.Charge(uint64(2 * bits.Len(uint(len(pages))))); err != nil {
		return nil, err
	}
	lo := sort.Search(len(pages), func(i int) bool {
		if strict {
			return lower.less(pages[i].hi)
		}
		return !pages[i].hi.less(lower)
	})
	hi := lo + sort.Search(len(pages)-lo, func(i int) bool { return !pages[lo+i].lo.Before(end) })
	return pages[lo:hi], nil
}

// tryRawPages uses the cache when every overlapping segment has coverage and
// the segment time ranges are strictly ordered. Ties or backfill across blocks
// use the normal ordered merge, as do wide unfiltered and uncovered scans.
func (g *generation) tryRawPages(ctx context.Context, lower Position, strict bool, end time.Time,
	literal string, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) (bool, error) {
	if g.info.ArchiveCount == 0 {
		trace.Log(ctx, "query.raw-page", "no archive")
		return false, nil
	}
	if literal != "" && len(literal) < rawIndexWindow {
		trace.Log(ctx, "query.raw-page", "short literal")
		return false, nil
	}
	type source struct {
		seg   *segment
		pages []rawPage
	}
	var sources [residentArchiveBlocks]source
	n, pageCount := 0, 0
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
		if n == len(sources) || len(s.search) == 0 || len(s.search[0].pages) == 0 {
			trace.Log(ctx, "query.raw-page", "incomplete coverage")
			return false, nil
		}
		if n > 0 && !sources[n-1].seg.hi.Before(s.lo) {
			trace.Log(ctx, "query.raw-page", "overlapping segments")
			return false, nil
		}
		pages, err := rawPagesInRange(s.search[0].pages, lower, strict, end, work)
		if err != nil {
			return true, err
		}
		pageCount += len(pages)
		if literal == "" && pageCount > rawWindowPages {
			trace.Log(ctx, "query.raw-page", "wide window")
			return false, nil
		}
		sources[n] = source{s, pages}
		n++
	}
	if n == 0 {
		trace.Log(ctx, "query.raw-page", "outside archive")
		return true, ctx.Err()
	}
	trace.Log(ctx, "query.raw-page", "covered")
	var scratch *rawPageScratch
	select {
	case scratch = <-rawPageDecoders:
	default:
		scratch = new(rawPageScratch)
	}
	defer func() {
		select {
		case rawPageDecoders <- scratch:
		default:
			if scratch.decoder != nil {
				scratch.decoder.Close()
			}
		}
	}()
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
		if err := scanRawPages(ctx, source.seg, source.pages, scratch, lower, strict, end, needle, probes, signature, work, visit); err != nil {
			return true, err
		}
	}
	return true, ctx.Err()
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
		if err := work.Charge(uint64((len(p.data) + p.size + 15) / 16)); err != nil {
			return err
		}
		data, err := scratch.decode(p)
		if err != nil {
			return segmentError(seg.name, err)
		}
		decoded++
		records := rawPageRecords(data[len(data)-p.rows*rawPageRecordBytes:])
		lo, hi, err := records.bounds(p, lower, strict, end, work)
		if err != nil {
			return err
		}
		mask &= rawPageRowMask(hi) &^ rawPageRowMask(lo)
		for mask != 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			j := bits.TrailingZeros32(mask)
			mask &= mask - 1
			line := records.line(data, j)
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
