package history

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sort"
	"time"

	"bog/internal/store"
)

// The directory stays readable without inflating the original lines. Most
// pages can represent keys as nanosecond and ordinal offsets from the first
// row. Use full keys for sparse timestamps or out-of-order append ordinals.
const (
	rawPageRecordBytes      = 22
	rawPageShortRecordBytes = 8
)

func (b *rawPageBuilder) appendRecords(dst []byte) []byte {
	base := b.keys[0]
	for i, key := range b.keys[:b.n] {
		if b.short {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(key.Time.Sub(base.Time)))
			dst = binary.LittleEndian.AppendUint16(dst, uint16(key.Ordinal-base.Ordinal))
		} else {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(key.Time.Unix()))
			dst = binary.LittleEndian.AppendUint32(dst, uint32(key.Time.Nanosecond()))
			dst = binary.LittleEndian.AppendUint64(dst, key.Ordinal)
		}
		dst = binary.LittleEndian.AppendUint16(dst, b.ends[i])
	}
	return dst
}

func (b *rawPageBuilder) addRecord(key Position) {
	if b.n == 0 {
		b.short = true
	} else if b.short {
		base := b.keys[0]
		delta := key.Time.Sub(base.Time)
		b.short = delta >= 0 && delta <= math.MaxUint32 &&
			key.Ordinal >= base.Ordinal && key.Ordinal-base.Ordinal <= math.MaxUint16
	}
	b.keys[b.n], b.ends[b.n] = key, uint16(len(b.plain))
}

type rawPageRecords struct {
	page  *rawPage
	data  []byte
	width int
}

func (p *rawPage) records() rawPageRecords {
	width := rawPageRecordBytes
	if p.short {
		width = rawPageShortRecordBytes
	}
	return rawPageRecords{p, p.data[len(p.data)-p.rows*width:], width}
}

func (r rawPageRecords) key(i int) Position {
	at := r.data[i*r.width:]
	if r.width == rawPageShortRecordBytes {
		return Position{r.page.lo.Add(time.Duration(binary.LittleEndian.Uint32(at))),
			r.page.ordinal + uint64(binary.LittleEndian.Uint16(at[4:]))}
	}
	sec := int64(binary.LittleEndian.Uint64(at))
	ns := int64(binary.LittleEndian.Uint32(at[8:]))
	return Position{time.Unix(sec, ns).UTC(), binary.LittleEndian.Uint64(at[12:])}
}

func (r rawPageRecords) line(data []byte, i int) []byte {
	end := binary.LittleEndian.Uint16(r.data[(i+1)*r.width-2:])
	var start uint16
	if i != 0 {
		start = binary.LittleEndian.Uint16(r.data[i*r.width-2:])
	}
	return data[start:end]
}

func (r rawPageRecords) bounds(lower Position, strict bool, end time.Time, work *store.QueryWork) (uint32, error) {
	p := r.page
	lo, hi := 0, p.rows
	if p.lo.Before(lower.Time) || p.lo.Equal(lower.Time) && (lower.Ordinal != 0 || strict) {
		if err := work.Charge(uint64(bits.Len(uint(hi)))); err != nil {
			return 0, err
		}
		if p.short {
			delta := uint64(lower.Time.Sub(p.lo))
			lo = sort.Search(hi, func(i int) bool {
				record := r.data[i*rawPageShortRecordBytes:]
				offset := uint64(binary.LittleEndian.Uint32(record))
				if offset != delta {
					return offset > delta
				}
				ordinal := p.ordinal + uint64(binary.LittleEndian.Uint16(record[4:]))
				return ordinal > lower.Ordinal || ordinal == lower.Ordinal && !strict
			})
		} else {
			lo = sort.Search(hi, func(i int) bool {
				key := r.key(i)
				if strict {
					return lower.less(key)
				}
				return !key.less(lower)
			})
		}
	}
	if !p.hi.Time.Before(end) {
		if err := work.Charge(uint64(bits.Len(uint(hi - lo)))); err != nil {
			return 0, err
		}
		if p.short && end.After(p.lo) {
			delta := uint64(end.Sub(p.lo))
			hi = lo + sort.Search(hi-lo, func(i int) bool {
				return uint64(binary.LittleEndian.Uint32(r.data[(lo+i)*rawPageShortRecordBytes:])) >= delta
			})
		} else {
			hi = lo + sort.Search(hi-lo, func(i int) bool { return !r.key(lo + i).Time.Before(end) })
		}
	}
	return rawPageRowMask(hi) &^ rawPageRowMask(lo), nil
}

func rawPageRowMask(n int) uint32 { return uint32(1)<<n - 1 }

// Seek the lower page first. For a bounded window, one comparison beyond
// the limit can reject a wide scan, and the upper seek examines only the
// remaining page budget. A true flag asks the caller to use its fallback.
func rawPagesInRange(pages []rawPage, lower Position, strict bool, end time.Time, limit int, work *store.QueryWork) ([]rawPage, bool, error) {
	if err := work.Charge(2); err != nil {
		return nil, false, err
	}
	lo := 0
	first := pages[0].lo
	if !first.Before(end) {
		return nil, false, nil
	}
	if first.Before(lower.Time) || first.Equal(lower.Time) && (lower.Ordinal != 0 || strict) {
		if err := work.Charge(uint64(bits.Len(uint(len(pages))))); err != nil {
			return nil, false, err
		}
		lo = sort.Search(len(pages), func(i int) bool {
			if strict {
				return lower.less(pages[i].hi)
			}
			return !pages[i].hi.less(lower)
		})
	}
	pages = pages[lo:]
	if limit < len(pages) {
		if err := work.Charge(1); err != nil {
			return nil, false, err
		}
		if pages[limit].lo.Before(end) {
			return nil, true, nil
		}
		pages = pages[:limit]
	}
	if len(pages) != 0 && !pages[len(pages)-1].hi.Time.Before(end) {
		if err := work.Charge(uint64(bits.Len(uint(len(pages))))); err != nil {
			return nil, false, err
		}
		hi := sort.Search(len(pages), func(i int) bool { return !pages[i].lo.Before(end) })
		pages = pages[:hi]
	}
	return pages, false, nil
}
