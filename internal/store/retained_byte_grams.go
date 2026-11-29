package store

const (
	sevenGramSize = 7
	// SevenByteGramFilterBytes is the extra bitmap backing for seven-byte
	// windows. The separate region keeps their occupancy independent of
	// the smaller windows. In the common-six-byte regression fixtures,
	// 4 KiB and 8 KiB both admitted only the two ranges or frames with hits.
	SevenByteGramFilterBytes = 4 << 10
	sevenGramBits            = SevenByteGramFilterBytes * 8
	// MaxRetainedByteGramProbes bounds the scratch and per-summary testing
	// for both the six-byte and seven-byte samples.
	MaxRetainedByteGramProbes = 2 * MaxByteGramProbes
)

// RetainedByteGramFilter summarizes complete lines in a checkpoint range or
// committed WAL frame. Its zero value allows exact scans. Populate a filter
// privately and publish it read-only.
type RetainedByteGramFilter struct {
	short *ByteGramFilter
	seven *[SevenByteGramFilterBytes / 8]uint64
}

// NewRetainedByteGramFilter allocates ByteGramFilterBytes of bitmap backing
// and, when withSeven is set, another SevenByteGramFilterBytes.
func NewRetainedByteGramFilter(withSeven bool) RetainedByteGramFilter {
	f := RetainedByteGramFilter{short: new(ByteGramFilter)}
	if withSeven {
		f.seven = new([SevenByteGramFilterBytes / 8]uint64)
	}
	return f
}

// BitmapBytes reports the backing held by this summary.
func (f RetainedByteGramFilter) BitmapBytes() int {
	if f.seven != nil {
		return ByteGramFilterBytes + SevenByteGramFilterBytes
	}
	if f.short != nil {
		return ByteGramFilterBytes
	}
	return 0
}

// AddLine records the exact bytes of one line and retains no input bytes.
func (f RetainedByteGramFilter) AddLine(line []byte) {
	f.short.AddLine(line)
	if f.seven == nil || len(line) < sevenGramSize {
		return
	}
	gram := sixByteGram(line)
	for _, c := range line[sixGramSize:] {
		gram |= uint64(c) << 48
		hash := gramHash(gram)
		for j := range uint64(gramHashes) {
			bit := gramBit(hash, j, 0, sevenGramBits)
			f.seven[bit/64] |= uint64(1) << (bit % 64)
		}
		gram >>= 8
	}
}

// RetainedByteGramProbes holds positions for both bitmap regions. Its zero
// value represents an empty literal.
type RetainedByteGramProbes struct {
	short, seven []uint64
}

// RetainedByteGramProbeCount returns the number of positions prepared by
// PrepareRetainedByteGramProbes and the maximum bit tests per summary.
func RetainedByteGramProbeCount(literal string) int {
	count := byteGramProbeCount(len(literal), sixGramSize)
	if len(literal) >= sevenGramSize {
		count += byteGramProbeCount(len(literal), sevenGramSize)
	}
	return count
}

// PrepareRetainedByteGramProbes uses the supplied scratch from its start.
// It probes literals through six bytes as a single window (an individual
// byte is exact). For longer literals it samples up to 32 windows of each
// of six and seven bytes, evenly spaced and including both endpoints.
func PrepareRetainedByteGramProbes(scratch []uint64, literal string) RetainedByteGramProbes {
	positions := appendByteGramProbes(scratch[:0], literal, sixGramSize)
	short := len(positions)
	if len(literal) >= sevenGramSize {
		windows := len(literal) - sevenGramSize + 1
		samples := min(windows, sampledGrams)
		for i := range samples {
			pos := sampledGramStart(i, windows, samples)
			gram := sixByteGram(literal[pos:]) | uint64(literal[pos+sixGramSize])<<48
			hash := gramHash(gram)
			for j := range uint64(gramHashes) {
				positions = append(positions, gramBit(hash, j, 0, sevenGramBits))
			}
		}
	}
	return RetainedByteGramProbes{short: positions[:short], seven: positions[short:]}
}

// Count returns the number of prepared bit positions.
func (p RetainedByteGramProbes) Count() uint64 { return uint64(len(p.short) + len(p.seven)) }

// MayContain rules out a match only when an available bitmap lacks a probe.
// A positive or unavailable summary requires exact verification.
func (f RetainedByteGramFilter) MayContain(p RetainedByteGramProbes) bool {
	if !f.short.MayContain(p.short) {
		return false
	}
	if f.seven != nil {
		for _, bit := range p.seven {
			if f.seven[bit/64]&(uint64(1)<<(bit%64)) == 0 {
				return false
			}
		}
	}
	return true
}
