package history

import (
	"encoding/binary"
	"math/bits"
	"sort"
	"time"

	"bog/internal/store"
)

// Raw pages are built only from the verified block walk. They keep the
// original line bytes together, followed by a fixed-width directory containing
// timestamp, append ordinal, and cumulative line end. The directory lives
// inside the same bounded page backing and is compressed with the lines.
const rawPageRecordBytes = 22

func putRawPageRecord(dst []byte, key Position, end int) {
	binary.LittleEndian.PutUint64(dst, uint64(key.Time.Unix()))
	binary.LittleEndian.PutUint32(dst[8:], uint32(key.Time.Nanosecond()))
	binary.LittleEndian.PutUint64(dst[12:], key.Ordinal)
	binary.LittleEndian.PutUint16(dst[20:], uint16(end))
}

type rawPageRecords []byte

func (r rawPageRecords) key(i int) Position {
	at := r[i*rawPageRecordBytes:][:rawPageRecordBytes]
	sec := int64(binary.LittleEndian.Uint64(at))
	ns := int64(binary.LittleEndian.Uint32(at[8:]))
	return Position{time.Unix(sec, ns).UTC(), binary.LittleEndian.Uint64(at[12:])}
}

func (r rawPageRecords) line(data []byte, i int) []byte {
	end := binary.LittleEndian.Uint16(r[(i+1)*rawPageRecordBytes-2:])
	var start uint16
	if i != 0 {
		start = binary.LittleEndian.Uint16(r[i*rawPageRecordBytes-2:])
	}
	return data[start:end]
}

func (r rawPageRecords) bounds(p *rawPage, lower Position, strict bool, end time.Time, work *store.QueryWork) (int, int, error) {
	lo, hi := 0, len(r)/rawPageRecordBytes
	if !p.lo.After(lower.Time) && (!p.lo.Equal(lower.Time) || lower.Ordinal != 0 || strict) {
		if err := work.Charge(uint64(bits.Len(uint(hi)))); err != nil {
			return 0, 0, err
		}
		lo = sort.Search(hi, func(i int) bool {
			key := r.key(i)
			if strict {
				return lower.less(key)
			}
			return !key.less(lower)
		})
	}
	if !p.hi.Time.Before(end) {
		if err := work.Charge(uint64(bits.Len(uint(hi - lo)))); err != nil {
			return 0, 0, err
		}
		hi = lo + sort.Search(hi-lo, func(i int) bool { return !r.key(lo + i).Time.Before(end) })
	}
	return lo, hi, nil
}

func rawPageRowMask(n int) uint32 { return uint32(1)<<n - 1 }
