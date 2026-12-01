package store

import "encoding/binary"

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

func (b *ByteGramFilter) set(bit uint64) {
	b.bits[bit/64] |= uint64(1) << (bit % 64)
}

// Keep the fixed widths visible to the compiler so each modulo can use
// constant arithmetic. Unroll the three probes to share their hash stride.
func (b *ByteGramFilter) addHash(hash, offset, width uint64) {
	step := hash>>32 | 1
	b.set(offset + hash%width)
	b.set(offset + (hash+step)%width)
	b.set(offset + (hash+step+step)%width)
}

// AddLine records every window within line. It does not retain the input.
func (b *ByteGramFilter) AddLine(line []byte) {
	for _, c := range line {
		b.bits[c/64] |= uint64(1) << (c % 64)
	}
	for i := range len(line) - (pairGramSize - 1) {
		b.addHash(gramHash(uint64(binary.LittleEndian.Uint16(line[i:]))), pairOffset, pairBits)
	}
	for i := range len(line) - (threeGramSize - 1) {
		b.addHash(gramHash(threeByteGram(line[i:])), threeOffset, threeGramBits)
	}
	for i := range len(line) - (fourGramSize - 1) {
		b.addHash(gramHash(uint64(binary.LittleEndian.Uint32(line[i:]))), fourOffset, fourGramBits)
	}
	for i := range len(line) - (fiveGramSize - 1) {
		gram := uint64(binary.LittleEndian.Uint32(line[i:])) | uint64(line[i+4])<<32
		b.addHash(gramHash(gram), fiveOffset, fiveGramBits)
	}
	for i := range len(line) - (sixGramSize - 1) {
		gram := uint64(binary.LittleEndian.Uint32(line[i:])) | uint64(binary.LittleEndian.Uint16(line[i+4:]))<<32
		b.addHash(gramHash(gram), sixOffset, sixGramBits)
	}
}

// ByteGramProbeCount returns the number of positions for the in-memory
// Store's probes, which use windows up to five bytes.
func ByteGramProbeCount(literal string) int {
	return byteGramProbeCount(len(literal), fiveGramSize)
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
		pos := sampledGramStart(i, grams, probes)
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

func sampledGramStart(i, windows, samples int) int {
	return int(uint64(i) * uint64(windows-1) / uint64(max(1, samples-1)))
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
