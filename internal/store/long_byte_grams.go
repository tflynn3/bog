package store

const (
	// LongByteGramSize is the window width in raw bytes.
	LongByteGramSize = 22
	// LongByteGramFilterBytes is the backing size of one summary.
	LongByteGramFilterBytes = 16 << 10
	// MaxLongByteGramProbes bounds query scratch and probes per summary.
	MaxLongByteGramProbes = sampledGrams * longGramHashes

	longGramBits          = LongByteGramFilterBytes * 8
	longGramHashes        = 3
	longGramBase   uint64 = 0x100000001b3
)

// A shift multiplies the outgoing byte's coefficient by one more power.
var longGramOutgoing = func() [256]uint64 {
	power := uint64(1)
	for range LongByteGramSize {
		power *= longGramBase
	}
	var outgoing [256]uint64
	for i := range outgoing {
		outgoing[i] = uint64(i) * power
	}
	return outgoing
}()

// LongByteGramFilter summarizes the 22-byte windows of complete raw lines.
// Its zero value covers no lines. Build it privately and publish it read-only
// after adding every line in the covered range. A nil filter permits scanning.
type LongByteGramFilter struct {
	bits [LongByteGramFilterBytes / 8]uint64
}

func longGram[T string | []byte](window T) uint64 {
	var hash uint64
	for i := range LongByteGramSize {
		hash = hash*longGramBase + uint64(window[i])
	}
	return hash
}

func longGramPositions(gram uint64) (uint64, uint64, uint64) {
	hash := gramHash(gram)
	const mask = longGramBits - 1
	return hash & mask, (hash >> 21) & mask, (hash >> 42) & mask
}

// AddLine records every window within line in one rolling pass.
func (f *LongByteGramFilter) AddLine(line []byte) {
	if f == nil || len(line) < LongByteGramSize {
		return
	}
	hash := longGram(line)
	f.add(hash)
	for i, c := range line[LongByteGramSize:] {
		hash = hash*longGramBase + uint64(c) - longGramOutgoing[line[i]]
		f.add(hash)
	}
}

func (f *LongByteGramFilter) add(gram uint64) {
	a, b, c := longGramPositions(gram)
	f.bits[a/64] |= uint64(1) << (a % 64)
	f.bits[b/64] |= uint64(1) << (b % 64)
	f.bits[c/64] |= uint64(1) << (c % 64)
}

// LongByteGramProbeCount bounds bit tests per filter and scratch entries.
func LongByteGramProbeCount(literal string) int {
	return longGramHashes * min(sampledGrams, max(0, len(literal)-LongByteGramSize+1))
}

// LongByteGramPreparationWork charges the bytes hashed and bit positions
// prepared. It must be reserved before building the probes.
func LongByteGramPreparationWork(literal string) uint64 {
	return uint64(LongByteGramProbeCount(literal)/longGramHashes) * (LongByteGramSize + longGramHashes)
}

// AppendLongByteGramProbes samples up to 32 complete windows including both
// endpoints. Literals shorter than a window add no probes.
func AppendLongByteGramProbes(dst []uint64, literal string) []uint64 {
	windows := len(literal) - LongByteGramSize + 1
	samples := min(windows, sampledGrams)
	for i := 0; i < samples; i++ {
		start := sampledGramStart(i, windows, samples)
		a, b, c := longGramPositions(longGram(literal[start:]))
		dst = append(dst, a, b, c)
	}
	return dst
}

// MayContain reports whether all probed bits are present. Only a negative
// result is conclusive.
func (f *LongByteGramFilter) MayContain(probes []uint64) bool {
	if f == nil {
		return true
	}
	for _, bit := range probes {
		if f.bits[bit/64]&(uint64(1)<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}
