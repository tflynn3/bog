package store

const (
	// ByteGramSize is the minimum literal length for probing, in bytes.
	ByteGramSize   = 2
	threeGramSize  = 3
	longGramSize   = 4
	bitmapWords    = 512 // 4 KiB per filter
	pairBits       = 4096
	longerGramBits = (bitmapWords*64 - pairBits) / 2
	gramHashes     = 3
	sampledGrams   = 32
	// MaxByteGramProbes bounds per-query probe storage and testing.
	MaxByteGramProbes = sampledGrams * gramHashes
)

// ByteGramFilter summarizes two-, three-, and four-byte windows in complete
// lines. Pairs have a smaller region because they have fewer possible values.
// Each width has its own region of the same 4 KiB bitmap.
// A zero filter summarizes no lines. Publish a populated filter read-only.
type ByteGramFilter struct {
	bits [bitmapWords]uint64
}

func pairGram[T string | []byte](s T) uint64 {
	return uint64(s[0]) | uint64(s[1])<<8
}

func threeByteGram[T string | []byte](s T) uint64 {
	return pairGram(s) | uint64(s[2])<<16
}

func gramHash(x uint64) uint64 {
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	return x ^ (x >> 16)
}

func gramBit(hash, i, offset, width uint64) uint64 {
	return offset + (hash+i*(hash>>32|1))%width
}

func (b *ByteGramFilter) addGram(gram, offset, width uint64) {
	hash := gramHash(gram)
	for j := range uint64(gramHashes) {
		bit := gramBit(hash, j, offset, width)
		b.bits[bit/64] |= uint64(1) << (bit % 64)
	}
}

// AddLine records every window within line. It does not retain the input.
func (b *ByteGramFilter) AddLine(line []byte) {
	for i := 0; i+ByteGramSize <= len(line); i++ {
		b.addGram(pairGram(line[i:]), 0, pairBits)
	}
	for i := 0; i+threeGramSize <= len(line); i++ {
		b.addGram(threeByteGram(line[i:]), pairBits, longerGramBits)
	}
	for i := 0; i+longGramSize <= len(line); i++ {
		b.addGram(threeByteGram(line[i:])|uint64(line[i+threeGramSize])<<24, pairBits+longerGramBits, longerGramBits)
	}
}

func gramSize(literal string) int {
	return max(ByteGramSize, min(len(literal), longGramSize))
}

// ByteGramProbeCount returns the number of positions needed for literal.
func ByteGramProbeCount(literal string) int {
	return min(max(0, len(literal)-gramSize(literal)+1), sampledGrams) * gramHashes
}

// AppendByteGramProbes appends positions for a single two- or three-byte window
// or up to 32 evenly spaced four-byte windows. Shorter literals add no probes.
// A scan can reuse these positions for every filter.
func AppendByteGramProbes(dst []uint64, literal string) []uint64 {
	size := gramSize(literal)
	grams := len(literal) - size + 1
	probes := ByteGramProbeCount(literal) / gramHashes
	for i := 0; i < probes; i++ {
		pos := int(uint64(i) * uint64(grams-1) / uint64(max(1, probes-1)))
		var gram, offset, width uint64
		switch size {
		case ByteGramSize:
			gram, width = pairGram(literal[pos:]), pairBits
		case threeGramSize:
			gram, offset, width = threeByteGram(literal[pos:]), pairBits, longerGramBits
		case longGramSize:
			gram = threeByteGram(literal[pos:]) | uint64(literal[pos+threeGramSize])<<24
			offset, width = pairBits+longerGramBits, longerGramBits
		}
		hash := gramHash(gram)
		for j := range uint64(gramHashes) {
			dst = append(dst, gramBit(hash, j, offset, width))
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
