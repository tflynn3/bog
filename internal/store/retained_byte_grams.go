package store

const (
	sevenGramSize           = 7
	eightGramSize           = 8
	retainedGramBitmapBytes = 4 << 10
	retainedGramBits        = retainedGramBitmapBytes * 8
	// MaxRetainedByteGramProbes bounds the scratch and per-summary testing
	// for the six-, seven-, and eight-byte samples.
	MaxRetainedByteGramProbes = 3 * MaxByteGramProbes
)

// RetainedByteGramTier selects how many byte-window sizes a summary covers.
type RetainedByteGramTier uint8

const (
	RetainedByteGramsNone RetainedByteGramTier = iota
	RetainedByteGramsThroughSix
	RetainedByteGramsThroughSeven
	RetainedByteGramsThroughEight
)

// BitmapBytes reports the backing needed to construct a summary at this tier.
func (tier RetainedByteGramTier) BitmapBytes() int {
	switch tier {
	case RetainedByteGramsThroughSix:
		return ByteGramFilterBytes
	case RetainedByteGramsThroughSeven:
		return ByteGramFilterBytes + retainedGramBitmapBytes
	case RetainedByteGramsThroughEight:
		return ByteGramFilterBytes + 2*retainedGramBitmapBytes
	default:
		return 0
	}
}

// RetainedByteGramFilter summarizes complete lines in a checkpoint range or
// committed WAL frame. Its zero value allows exact scans. Populate a filter
// privately and publish it read-only.
type RetainedByteGramFilter struct {
	short        *ByteGramFilter
	seven, eight *retainedGramBitmap
}

type retainedGramBitmap [retainedGramBitmapBytes / 8]uint64

// NewRetainedByteGramFilter allocates the bitmap backing for tier. Each
// additional window size has its own region with independent occupancy.
func NewRetainedByteGramFilter(tier RetainedByteGramTier) RetainedByteGramFilter {
	var f RetainedByteGramFilter
	if tier.BitmapBytes() == 0 {
		return f
	}
	f.short = new(ByteGramFilter)
	if tier >= RetainedByteGramsThroughSeven {
		f.seven = new(retainedGramBitmap)
	}
	if tier >= RetainedByteGramsThroughEight {
		f.eight = new(retainedGramBitmap)
	}
	return f
}

// BitmapBytes reports the backing held by this summary.
func (f RetainedByteGramFilter) BitmapBytes() int {
	switch {
	case f.eight != nil:
		return RetainedByteGramsThroughEight.BitmapBytes()
	case f.seven != nil:
		return RetainedByteGramsThroughSeven.BitmapBytes()
	case f.short != nil:
		return RetainedByteGramsThroughSix.BitmapBytes()
	default:
		return 0
	}
}

// AddLine records the exact bytes of one line and retains no input bytes.
func (f RetainedByteGramFilter) AddLine(line []byte) {
	if f.short != nil {
		f.short.AddLine(line)
	}
	f.seven.addLine(line, sevenGramSize)
	f.eight.addLine(line, eightGramSize)
}

func (b *retainedGramBitmap) addLine(line []byte, width int) {
	if b == nil || len(line) < width {
		return
	}
	gram := sixByteGram(line)
	if width == eightGramSize {
		gram |= uint64(line[sixGramSize]) << 48
	}
	shift := 8 * (width - 1)
	for _, c := range line[width-1:] {
		gram |= uint64(c) << shift
		hash := gramHash(gram)
		for j := range uint64(gramHashes) {
			bit := gramBit(hash, j, 0, retainedGramBits)
			b[bit/64] |= uint64(1) << (bit % 64)
		}
		gram >>= 8
	}
}

// RetainedByteGramProbes holds positions for all bitmap regions. Its zero
// value represents an empty literal.
type RetainedByteGramProbes struct {
	short, seven, eight []uint64
}

// RetainedByteGramProbeCount returns the number of positions prepared by
// PrepareRetainedByteGramProbes and an upper bound on bit tests per summary.
func RetainedByteGramProbeCount(literal string) int {
	count := byteGramProbeCount(len(literal), sixGramSize)
	if len(literal) >= sevenGramSize {
		count += byteGramProbeCount(len(literal), sevenGramSize)
	}
	if len(literal) >= eightGramSize {
		count += byteGramProbeCount(len(literal), eightGramSize)
	}
	return count
}

// PrepareRetainedByteGramProbes uses the supplied scratch from its start.
// It probes literals through six bytes as a single window (an individual
// byte is exact). For longer literals it samples up to 32 windows of each
// applicable width (six, seven, and eight), evenly spaced with both endpoints.
func PrepareRetainedByteGramProbes(scratch []uint64, literal string) RetainedByteGramProbes {
	short := appendByteGramProbes(scratch[:0], literal, sixGramSize)
	seven := appendRetainedGramProbes(short, literal, sevenGramSize)
	eight := appendRetainedGramProbes(seven, literal, eightGramSize)
	return RetainedByteGramProbes{
		short: eight[:len(short)],
		seven: eight[len(short):len(seven)],
		eight: eight[len(seven):],
	}
}

func appendRetainedGramProbes(dst []uint64, literal string, width int) []uint64 {
	windows := len(literal) - width + 1
	samples := min(windows, sampledGrams)
	for i := 0; i < samples; i++ {
		pos := sampledGramStart(i, windows, samples)
		gram := sixByteGram(literal[pos:]) | uint64(literal[pos+sixGramSize])<<48
		if width == eightGramSize {
			gram |= uint64(literal[pos+sevenGramSize]) << 56
		}
		hash := gramHash(gram)
		for j := range uint64(gramHashes) {
			dst = append(dst, gramBit(hash, j, 0, retainedGramBits))
		}
	}
	return dst
}

// Count returns the number of prepared bit positions.
func (p RetainedByteGramProbes) Count() uint64 {
	return uint64(len(p.short) + len(p.seven) + len(p.eight))
}

// MayContain rules out a match only when an available bitmap lacks a probe.
// A positive or unavailable summary requires exact verification.
func (f RetainedByteGramFilter) MayContain(p RetainedByteGramProbes) bool {
	return f.eight.mayContain(p.eight) && f.seven.mayContain(p.seven) && f.short.MayContain(p.short)
}

func (b *retainedGramBitmap) mayContain(probes []uint64) bool {
	if b == nil {
		return true
	}
	for _, bit := range probes {
		if b[bit/64]&(uint64(1)<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}
