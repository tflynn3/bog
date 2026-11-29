package store

const (
	// ByteGramSize is the minimum literal length for probing, in bytes.
	ByteGramSize  = 1
	pairGramSize  = 2
	threeGramSize = 3
	fourGramSize  = 4
	fiveGramSize  = 5
	sixGramSize   = 6
	// ByteGramFilterBytes is the backing size of one summary.
	ByteGramFilterBytes = 4 << 10
	bitmapWords         = ByteGramFilterBytes / 8
	byteBits            = 1 << 8
	pairBits            = 4 << 10
	// Leave room for a separate six-byte region while keeping the four-byte
	// allocation that serves short literals in densely populated summaries.
	threeGramBits = 10 << 10
	fourGramBits  = 6 << 10
	fiveGramBits  = 4 << 10
	pairOffset    = byteBits
	threeOffset   = pairOffset + pairBits
	fourOffset    = threeOffset + threeGramBits
	fiveOffset    = fourOffset + fourGramBits
	sixOffset     = fiveOffset + fiveGramBits
	sixGramBits   = bitmapWords*64 - sixOffset
	gramHashes    = 3
	sampledGrams  = 32
	// MaxByteGramProbes bounds per-query probe storage and testing.
	MaxByteGramProbes = sampledGrams * gramHashes
)

// ByteGramFilter summarizes complete lines in a 4 KiB bitmap. It records
// individual bytes exactly and hashes two- through six-byte windows into
// separate regions. A zero filter summarizes no lines. Publish a populated
// filter read-only.
type ByteGramFilter struct {
	bits [bitmapWords]uint64
}

func pairGram[T string | []byte](s T) uint64 {
	return uint64(s[0]) | uint64(s[1])<<8
}

func threeByteGram[T string | []byte](s T) uint64 {
	return pairGram(s) | uint64(s[2])<<16
}

func fourByteGram[T string | []byte](s T) uint64 {
	return threeByteGram(s) | uint64(s[3])<<24
}

func fiveByteGram[T string | []byte](s T) uint64 {
	return fourByteGram(s) | uint64(s[4])<<32
}

func sixByteGram[T string | []byte](s T) uint64 {
	return fiveByteGram(s) | uint64(s[5])<<40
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
	for _, c := range line {
		b.bits[c/64] |= uint64(1) << (c % 64)
	}
	for i := 0; i+pairGramSize <= len(line); i++ {
		b.addGram(pairGram(line[i:]), pairOffset, pairBits)
	}
	for i := 0; i+threeGramSize <= len(line); i++ {
		b.addGram(threeByteGram(line[i:]), threeOffset, threeGramBits)
	}
	for i := 0; i+fourGramSize <= len(line); i++ {
		b.addGram(fourByteGram(line[i:]), fourOffset, fourGramBits)
	}
	for i := 0; i+fiveGramSize <= len(line); i++ {
		b.addGram(fiveByteGram(line[i:]), fiveOffset, fiveGramBits)
	}
	for i := 0; i+sixGramSize <= len(line); i++ {
		b.addGram(sixByteGram(line[i:]), sixOffset, sixGramBits)
	}
}

// ByteGramProbeCount returns the number of positions for the in-memory
// Store's probes, which use windows up to five bytes.
func ByteGramProbeCount(literal string) int {
	return byteGramProbeCount(len(literal), fiveGramSize)
}

// RetainedByteGramProbeCount returns the number of positions needed by
// AppendRetainedByteGramProbes.
func RetainedByteGramProbeCount(literal string) int {
	return byteGramProbeCount(len(literal), sixGramSize)
}

func byteGramProbeCount(length, maxSize int) int {
	if length <= ByteGramSize {
		return length
	}
	return min(length-min(length, maxSize)+1, sampledGrams) * gramHashes
}

// AppendByteGramProbes appends one position for a single byte, hash positions
// for a complete two- to five-byte literal, or positions for up to 32 evenly
// spaced five-byte windows of a longer literal, including both endpoints.
// An empty literal adds no probes.
func AppendByteGramProbes(dst []uint64, literal string) []uint64 {
	return appendByteGramProbes(dst, literal, fiveGramSize)
}

// AppendRetainedByteGramProbes appends positions for the retained search.
// It tests one complete window for literals through six bytes and up to
// 32 evenly spaced six-byte windows (including both ends) for longer literals.
// A single byte uses its exact position. An empty literal adds no probes.
func AppendRetainedByteGramProbes(dst []uint64, literal string) []uint64 {
	return appendByteGramProbes(dst, literal, sixGramSize)
}

func appendByteGramProbes(dst []uint64, literal string, maxSize int) []uint64 {
	switch len(literal) {
	case 0:
		return dst
	case ByteGramSize:
		return append(dst, uint64(literal[0]))
	}
	size := min(len(literal), maxSize)
	grams := len(literal) - size + 1
	probes := min(grams, sampledGrams)
	for i := 0; i < probes; i++ {
		pos := int(uint64(i) * uint64(grams-1) / uint64(max(1, probes-1)))
		var gram, offset, width uint64
		switch size {
		case pairGramSize:
			gram, offset, width = pairGram(literal[pos:]), pairOffset, pairBits
		case threeGramSize:
			gram, offset, width = threeByteGram(literal[pos:]), threeOffset, threeGramBits
		case fourGramSize:
			gram, offset, width = fourByteGram(literal[pos:]), fourOffset, fourGramBits
		case fiveGramSize:
			gram, offset, width = fiveByteGram(literal[pos:]), fiveOffset, fiveGramBits
		case sixGramSize:
			gram, offset, width = sixByteGram(literal[pos:]), sixOffset, sixGramBits
		}
		hash := gramHash(gram)
		for j := range uint64(gramHashes) {
			dst = append(dst, gramBit(hash, j, offset, width))
		}
	}
	return dst
}

// MayContain reports whether all probed bits are present. Only false is
// conclusive. Empty probes and a nil filter allow the exact scan.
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
