package store

const (
	// ByteGramSize is measured in bytes, including for UTF-8 text.
	ByteGramSize = 4
	bitmapWords  = 512 // 4 KiB per filter
	gramHashes   = 3
	sampledGrams = 32
	// MaxByteGramProbes bounds per-query probe storage and testing.
	MaxByteGramProbes = sampledGrams * gramHashes
)

// ByteGramFilter summarizes four-byte windows over a set of complete lines.
// A zero filter summarizes no lines. Publish a populated filter read-only.
type ByteGramFilter struct {
	bits [bitmapWords]uint64
}

func gramHash[T string | []byte](s T) uint64 {
	x := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	return x ^ (x >> 16)
}

func gramBit(hash, i uint64) uint64 {
	return (hash + i*(hash>>32|1)) % (bitmapWords * 64)
}

// AddLine records every window within line. It does not retain the input.
func (b *ByteGramFilter) AddLine(line []byte) {
	for i := 0; i+ByteGramSize <= len(line); i++ {
		hash := gramHash(line[i:])
		for j := range uint64(gramHashes) {
			bit := gramBit(hash, j)
			b.bits[bit/64] |= uint64(1) << (bit % 64)
		}
	}
}

// ByteGramProbeCount returns the number of positions needed for literal.
func ByteGramProbeCount(literal string) int {
	return min(max(0, len(literal)-ByteGramSize+1), sampledGrams) * gramHashes
}

// AppendByteGramProbes appends positions for up to 32 evenly spaced windows
// so a scan can reuse the same probes for every filter.
func AppendByteGramProbes(dst []uint64, literal string) []uint64 {
	grams := len(literal) - ByteGramSize + 1
	probes := ByteGramProbeCount(literal) / gramHashes
	for i := 0; i < probes; i++ {
		pos := int(uint64(i) * uint64(grams-1) / uint64(max(1, probes-1)))
		hash := gramHash(literal[pos:])
		for j := range uint64(gramHashes) {
			dst = append(dst, gramBit(hash, j))
		}
	}
	return dst
}

// MayContain reports whether all bits prepared by AppendByteGramProbes are
// present. Only false is conclusive. Empty probes and a nil filter allow
// the exact scan.
func (b *ByteGramFilter) MayContain(probes []uint64) bool {
	if b == nil {
		return true
	}
	for _, bit := range probes {
		if b.bits[bit/64]&(uint64(1)<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}
