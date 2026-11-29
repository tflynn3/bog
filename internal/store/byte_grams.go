package store

const (
	// ByteGramSize is the minimum literal length for probing, in bytes.
	ByteGramSize    = 3
	longGramSize    = 4
	bitmapWords     = 512 // 4 KiB per filter
	bitsPerGramSize = bitmapWords * 64 / 2
	gramHashes      = 3
	sampledGrams    = 32
	// MaxByteGramProbes bounds per-query probe storage and testing.
	MaxByteGramProbes = sampledGrams * gramHashes
)

// ByteGramFilter summarizes three- and four-byte windows over complete lines.
// The two widths occupy separate regions of the same 4 KiB bitmap.
// A zero filter summarizes no lines. Publish a populated filter read-only.
type ByteGramFilter struct {
	bits [bitmapWords]uint64
}

func threeByteGram[T string | []byte](s T) uint64 {
	return uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16
}

func gramHash(x uint64) uint64 {
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	return x ^ (x >> 16)
}

func gramBit(hash, i, offset uint64) uint64 {
	return offset + (hash+i*(hash>>32|1))%bitsPerGramSize
}

func (b *ByteGramFilter) addGram(gram, offset uint64) {
	hash := gramHash(gram)
	for j := range uint64(gramHashes) {
		bit := gramBit(hash, j, offset)
		b.bits[bit/64] |= uint64(1) << (bit % 64)
	}
}

// AddLine records every window within line. It does not retain the input.
func (b *ByteGramFilter) AddLine(line []byte) {
	for i := 0; i+ByteGramSize <= len(line); i++ {
		b.addGram(threeByteGram(line[i:]), 0)
	}
	for i := 0; i+longGramSize <= len(line); i++ {
		b.addGram(threeByteGram(line[i:])|uint64(line[i+ByteGramSize])<<24, bitsPerGramSize)
	}
}

func gramSize(literal string) int {
	if len(literal) >= longGramSize {
		return longGramSize
	}
	return ByteGramSize
}

// ByteGramProbeCount returns the number of positions needed for literal.
func ByteGramProbeCount(literal string) int {
	return min(max(0, len(literal)-gramSize(literal)+1), sampledGrams) * gramHashes
}

// AppendByteGramProbes appends positions for a single three-byte window or
// up to 32 evenly spaced four-byte windows. Shorter literals add no probes.
// A scan can reuse these positions for every filter.
func AppendByteGramProbes(dst []uint64, literal string) []uint64 {
	size := gramSize(literal)
	grams := len(literal) - size + 1
	probes := ByteGramProbeCount(literal) / gramHashes
	for i := 0; i < probes; i++ {
		pos := int(uint64(i) * uint64(grams-1) / uint64(max(1, probes-1)))
		gram := threeByteGram(literal[pos:])
		var offset uint64
		if size == longGramSize {
			gram |= uint64(literal[pos+ByteGramSize]) << 24
			offset = bitsPerGramSize
		}
		hash := gramHash(gram)
		for j := range uint64(gramHashes) {
			dst = append(dst, gramBit(hash, j, offset))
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
