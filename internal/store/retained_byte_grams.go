package store

const (
	sevenGramSize           = 7
	eightGramSize           = 8
	nineGramSize            = 9
	retainedGramBitmapBytes = 4 << 10
	retainedGramBits        = retainedGramBitmapBytes * 8
	// MaxRetainedByteGramProbes bounds the scratch and per-summary testing
	// for the six- through nine-byte samples.
	MaxRetainedByteGramProbes = 4 * MaxByteGramProbes
)

// RetainedByteGramTier selects how many byte-window sizes a summary covers.
type RetainedByteGramTier uint8

const (
	RetainedByteGramsNone RetainedByteGramTier = iota
	RetainedByteGramsThroughSix
	RetainedByteGramsThroughSeven
	RetainedByteGramsThroughEight
	RetainedByteGramsThroughNine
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
	case RetainedByteGramsThroughNine:
		return ByteGramFilterBytes + 3*retainedGramBitmapBytes
	default:
		return 0
	}
}

// RetainedByteGramFilter summarizes complete lines in a checkpoint range or
// committed WAL frame. Its zero value allows exact scans. Populate a filter
// privately and publish it read-only.
type RetainedByteGramFilter struct {
	short              *ByteGramFilter
	seven, eight, nine *retainedGramBitmap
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
	if tier >= RetainedByteGramsThroughNine {
		f.nine = new(retainedGramBitmap)
	}
	return f
}

// BitmapBytes reports the backing held by this summary.
func (f RetainedByteGramFilter) BitmapBytes() int {
	switch {
	case f.nine != nil:
		return RetainedByteGramsThroughNine.BitmapBytes()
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
	f.nine.addNineByteWindows(line)
}

func sevenByteGram[T string | []byte](s T) uint64 {
	return sixByteGram(s) | uint64(s[6])<<48
}

func eightByteGram[T string | []byte](s T) uint64 {
	return sevenByteGram(s) | uint64(s[7])<<56
}

func nineByteGramHash(firstEight uint64, ninth byte) uint64 {
	// Mix the ninth byte into the full eight-byte word before hashing.
	return gramHash(firstEight ^ (uint64(ninth) * 0x9e3779b97f4a7c15))
}

func (b *retainedGramBitmap) addNineByteWindows(line []byte) {
	if b == nil || len(line) < nineGramSize {
		return
	}
	gram := eightByteGram(line)
	for _, c := range line[eightGramSize:] {
		b.addHash(nineByteGramHash(gram, c))
		gram = gram>>8 | uint64(c)<<56
	}
}

func (b *retainedGramBitmap) addLine(line []byte, width int) {
	if b == nil || len(line) < width {
		return
	}
	gram := sixByteGram(line)
	if width == eightGramSize {
		gram = sevenByteGram(line)
	}
	shift := 8 * (width - 1)
	for _, c := range line[width-1:] {
		gram |= uint64(c) << shift
		b.addHash(gramHash(gram))
		gram >>= 8
	}
}

func (b *retainedGramBitmap) addHash(hash uint64) {
	const mask = retainedGramBits - 1
	step := hash>>32 | 1
	a, c, d := hash&mask, (hash+step)&mask, (hash+step+step)&mask
	b[a/64] |= uint64(1) << (a % 64)
	b[c/64] |= uint64(1) << (c % 64)
	b[d/64] |= uint64(1) << (d % 64)
}

// RetainedByteGramProbes holds positions for all bitmap regions. Its zero
// value represents an empty literal.
type RetainedByteGramProbes struct {
	short, seven, eight, nine []uint64
}

// RetainedByteGramProbeCount returns the number of positions prepared by
// PrepareRetainedByteGramProbes and an upper bound on bit tests per summary.
func RetainedByteGramProbeCount(literal string) int {
	length := len(literal)
	count := byteGramProbeCount(length, sixGramSize)
	for width := sevenGramSize; width <= min(length, nineGramSize); width++ {
		count += byteGramProbeCount(length, width)
	}
	return count
}

// PrepareRetainedByteGramProbes uses the supplied scratch from its start.
// It probes literals through six bytes as a single window (an individual
// byte is exact). For longer literals it samples up to 32 windows of each
// applicable width (six through nine), evenly spaced with both endpoints.
func PrepareRetainedByteGramProbes(scratch []uint64, literal string) RetainedByteGramProbes {
	short := appendByteGramProbes(scratch[:0], literal, sixGramSize)
	seven := appendRetainedGramProbes(short, literal, sevenGramSize)
	eight := appendRetainedGramProbes(seven, literal, eightGramSize)
	nine := appendRetainedGramProbes(eight, literal, nineGramSize)
	return RetainedByteGramProbes{
		short: nine[:len(short)],
		seven: nine[len(short):len(seven)],
		eight: nine[len(seven):len(eight)],
		nine:  nine[len(eight):],
	}
}

func appendRetainedGramProbes(dst []uint64, literal string, width int) []uint64 {
	windows := len(literal) - width + 1
	samples := min(windows, sampledGrams)
	for i := 0; i < samples; i++ {
		pos := sampledGramStart(i, windows, samples)
		window := literal[pos:]
		var hash uint64
		switch width {
		case sevenGramSize:
			hash = gramHash(sevenByteGram(window))
		case eightGramSize:
			hash = gramHash(eightByteGram(window))
		case nineGramSize:
			hash = nineByteGramHash(eightByteGram(window), window[eightGramSize])
		}
		for j := range uint64(gramHashes) {
			dst = append(dst, gramBit(hash, j, 0, retainedGramBits))
		}
	}
	return dst
}

// Count returns the number of prepared bit positions.
func (p RetainedByteGramProbes) Count() uint64 {
	return uint64(len(p.short) + len(p.seven) + len(p.eight) + len(p.nine))
}

// MayContain rules out a match only when an available bitmap lacks a probe.
// A positive or unavailable summary requires exact verification.
func (f RetainedByteGramFilter) MayContain(p RetainedByteGramProbes) bool {
	return f.nine.mayContain(p.nine) && f.eight.mayContain(p.eight) && f.seven.mayContain(p.seven) && f.short.MayContain(p.short)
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
