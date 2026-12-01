package store

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"unsafe"
)

func TestRetainedByteGramBuilderMatchesWindowProbes(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for _, length := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 31, 257} {
		filter := NewRetainedByteGramFilter(RetainedByteGramsThroughNine)
		var short ByteGramFilter
		var long [3]retainedGramBitmap
		var scratch [MaxRetainedByteGramProbes]uint64
		for range 3 {
			line := make([]byte, length)
			for i := range line {
				line[i] = byte(random.Uint32())
			}
			filter.AddLine(line)
			for width := ByteGramSize; width <= nineGramSize; width++ {
				for i := 0; i+width <= len(line); i++ {
					p := PrepareRetainedByteGramProbes(scratch[:], string(line[i:i+width]))
					if width <= sixGramSize {
						for _, bit := range p.short {
							short.bits[bit/64] |= uint64(1) << (bit % 64)
						}
						continue
					}
					probes := [3][]uint64{p.seven, p.eight, p.nine}
					for _, bit := range probes[width-sevenGramSize] {
						long[width-sevenGramSize][bit/64] |= uint64(1) << (bit % 64)
					}
				}
			}
		}
		if short != *filter.short || long != [3]retainedGramBitmap{*filter.seven, *filter.eight, *filter.nine} {
			t.Fatalf("summary bitmap differs from complete window probes for line length %d", length)
		}
	}
}

func TestByteGramFilter(t *testing.T) {
	const line = "prefix café/blue [.*] suffix €"
	var filter ByteGramFilter
	filter.AddLine([]byte(line))
	filter.AddLine([]byte("OOM"))
	filter.AddLine([]byte("abcd"))
	filter.AddLine([]byte("wxyz"))
	filter.AddLine([]byte("E7"))
	filter.AddLine([]byte{0, 0xff, 0})
	filter.AddLine(nil)
	filter.AddLine([]byte("Q"))
	for _, tc := range []struct {
		literal string
		probes  int
		want    bool
	}{
		{"", 0, true},
		{"Z", 1, false},
		{"z", 1, true}, // Trailing byte of a multi-byte line.
		{"Q", 1, true}, // Only byte of its line.
		{"q", 1, false},
		{"?", 1, false},
		{"\x00", 1, true},
		{"\xff", 1, true},
		{"é", 3, true},
		{"É", 3, false},
		{"é/", 3, true},
		{"€", 3, true},
		{"E7", 3, true},
		{"e7", 3, false},
		{"Z9", 3, false},
		{"dw", 3, false}, // This pair would cross a row boundary.
		{"\x00\xff", 3, true},
		{"\xff\x00", 3, true},
		{"OOM", 3, true},
		{"oom", 3, false},
		{"EIO", 3, false},
		{"dwx", 3, false}, // This gram would cross a row boundary.
		{"OOM\x00", 3, false},
		{"café/blue", 18, true},
		{"[.*]", 3, true},
		{"suffix", 6, true},
		{"CAFÉ/blue", 18, false},
		{"cdwx", 3, false},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			var buffer [MaxByteGramProbes]uint64
			probes := AppendByteGramProbes(buffer[:0], tc.literal)
			if count := ByteGramProbeCount(tc.literal); len(probes) != tc.probes || count != tc.probes {
				t.Fatalf("prepared %d probes, counted %d, want %d", len(probes), count, tc.probes)
			}
			if got := filter.MayContain(probes); got != tc.want {
				t.Fatalf("MayContain(%q) = %t, want %t", tc.literal, got, tc.want)
			}
			if none := (*ByteGramFilter)(nil); !none.MayContain(probes) {
				t.Fatal("unavailable filter rejected exact scanning")
			}
		})
	}
}

func TestByteGramSingleBytePresence(t *testing.T) {
	var even, odd ByteGramFilter
	var evens [128]byte
	for i := range evens {
		evens[i] = byte(2 * i)
		odd.AddLine([]byte{byte(2*i + 1)})
	}
	even.AddLine(evens[:])

	var buffer = [2]uint64{12345}
	for i := range 256 {
		literal := string([]byte{byte(i)})
		probes := AppendByteGramProbes(buffer[:1], literal)
		if count := ByteGramProbeCount(literal); count != 1 || len(probes) != 2 || probes[0] != 12345 {
			t.Fatalf("count = %d, appended probes = %v for byte %#02x", count, probes, i)
		}
		if even.MayContain(probes[1:]) != (i%2 == 0) || odd.MayContain(probes[1:]) != (i%2 == 1) {
			t.Fatalf("incorrect presence for byte %#02x", i)
		}
	}
}

func TestByteGramPairFalsePositive(t *testing.T) {
	var empty, filter ByteGramFilter
	probes := AppendByteGramProbes(nil, "E7")
	if empty.MayContain(probes) {
		t.Fatal("empty summary admitted a two-byte candidate")
	}
	// These pairs collectively set the three probe bits for E7.
	filter.AddLine([]byte("6K h0 d+"))
	if !filter.MayContain(probes) {
		t.Fatal("pair collision fixture must require exact verification")
	}
}

func TestByteGramCompleteFiveByteWindow(t *testing.T) {
	var filter ByteGramFilter
	filter.AddLine([]byte("E502C F502A F502B"))
	filter.AddLine([]byte("E502"))
	filter.AddLine([]byte("A"))
	filter.AddLine([]byte{0, 1, 2, 3, 0xff})
	for _, tc := range []struct {
		literal string
		want    bool
	}{
		{"E502", true},
		{"502A", true},
		{"502B", true},
		{"E502C", true},
		{"F502A", true},
		{"E502A", false},
		{"E502B", false},
		{"\x00\x01\x02\x03\xff", true},
		{"\x00\x01\x02\x03\x00", false},
	} {
		var dst [MaxByteGramProbes]uint64
		probes := AppendByteGramProbes(dst[:0], tc.literal)
		if len(probes) != gramHashes || ByteGramProbeCount(tc.literal) != len(probes) {
			t.Errorf("probe count for %q = %d, want %d", tc.literal, len(probes), gramHashes)
		}
		if got := filter.MayContain(probes); got != tc.want {
			t.Errorf("MayContain(%q) = %t, want %t", tc.literal, got, tc.want)
		}
	}
	filter.AddLine([]byte("E502A"))
	if !filter.MayContain(AppendByteGramProbes(nil, "E502A")) {
		t.Fatal("filter rejected the complete five-byte match")
	}
}

func TestByteGramFilterSize(t *testing.T) {
	if ByteGramFilterBytes != 4<<10 {
		t.Fatalf("filter backing limit = %d bytes, want 4 KiB", ByteGramFilterBytes)
	}
	if size := unsafe.Sizeof(ByteGramFilter{}); size != ByteGramFilterBytes {
		t.Fatalf("filter size = %d bytes, want 4 KiB", size)
	}
}

func TestByteGramLongLiteralWithCommonFourByteWindows(t *testing.T) {
	for _, literal := range []string{"E502AX", "E502AX-retry", "E502BX", "E502BX-retry"} {
		t.Run(literal, func(t *testing.T) {
			var filter ByteGramFilter
			for _, line := range []string{"E502C", "F502AX-retry", "F502BX-retry", "e502AX-retry", "e502BX-retry"} {
				filter.AddLine([]byte(line))
			}
			for i := 0; i+4 <= len(literal); i++ {
				fragment := literal[i : i+4]
				if !filter.MayContain(AppendByteGramProbes(nil, fragment)) {
					t.Fatalf("decoys lack four-byte fragment %q", fragment)
				}
			}
			probes := AppendByteGramProbes(nil, literal)
			if want := (len(literal) - 4) * gramHashes; ByteGramProbeCount(literal) != want || len(probes) != want {
				t.Fatalf("counted %d and appended %d probes, want %d", ByteGramProbeCount(literal), len(probes), want)
			}
			if filter.MayContain(probes) {
				t.Fatal("decoys admitted the long literal")
			}
			filter.AddLine([]byte("prefix " + literal + " suffix"))
			if !filter.MayContain(probes) {
				t.Fatal("filter rejected the complete match")
			}
		})
	}
}

func TestByteGramLongLiteralRequiresExactVerification(t *testing.T) {
	var filter ByteGramFilter
	filter.AddLine([]byte("E502A"))
	filter.AddLine([]byte("502AX"))
	if !filter.MayContain(AppendByteGramProbes(nil, "E502AX")) {
		t.Fatal("five-byte windows in separate rows must allow the exact scan")
	}
}

func TestByteGramProbesSampleLongLiterals(t *testing.T) {
	literal := "ABCDE" + strings.Repeat("1234", 144) + "VWXYZ"
	var buffer = [MaxByteGramProbes + 1]uint64{12345}
	got := AppendByteGramProbes(buffer[:1], literal)
	if len(got) != len(buffer) || ByteGramProbeCount(literal) != MaxByteGramProbes ||
		&got[0] != &buffer[0] || got[0] != 12345 {
		t.Fatal("long literal exceeded the bounded scratch or changed the prefix")
	}
	probes := got[1:]
	if first := AppendByteGramProbes(nil, "ABCDE"); !slices.Equal(probes[:len(first)], first) {
		t.Fatal("sampling missed the first five-byte window")
	}
	if last := AppendByteGramProbes(nil, "VWXYZ"); !slices.Equal(probes[len(probes)-len(last):], last) {
		t.Fatal("sampling missed the last five-byte window")
	}
	var filter ByteGramFilter
	filter.AddLine([]byte("prefix " + literal + " suffix"))
	if !filter.MayContain(probes) {
		t.Fatal("filter rejected a long substring")
	}
	if filter.MayContain(AppendByteGramProbes(buffer[:0], "!"+literal[1:])) {
		t.Fatal("filter missed the changed leading window")
	}
	if filter.MayContain(AppendByteGramProbes(buffer[:0], literal[:len(literal)-1]+"!")) {
		t.Fatal("filter missed the changed trailing window")
	}
}

func TestRetainedByteGramCompleteSixByteWindow(t *testing.T) {
	const hit, miss = "E502AX-retry", "E502BX-retry"
	filter := NewRetainedByteGramFilter(RetainedByteGramsThroughSix)
	decoys := []string{"E502A-cancel", "F502AX-retry", "E502B-cancel", "F502BX-retry"}
	for _, line := range decoys {
		filter.AddLine([]byte(line))
	}
	for _, tc := range []struct {
		literal string
		probes  int
	}{
		{"E502AX", 3},
		{"E502BX", 3},
		{hit, 66},
		{miss, 66},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			for i := 0; i+5 <= len(tc.literal); i++ {
				fragment := tc.literal[i : i+5]
				if !slices.ContainsFunc(decoys, func(line string) bool { return strings.Contains(line, fragment) }) ||
					!filter.MayContain(PrepareRetainedByteGramProbes(nil, fragment)) {
					t.Fatalf("decoys lack five-byte fragment %q", fragment)
				}
			}
			var buf [MaxRetainedByteGramProbes]uint64
			probes := PrepareRetainedByteGramProbes(buf[:], tc.literal)
			if count := RetainedByteGramProbeCount(tc.literal); int(probes.Count()) != tc.probes || count != tc.probes {
				t.Fatalf("prepared %d probes, counted %d, want %d", probes.Count(), count, tc.probes)
			}
			if filter.MayContain(probes) {
				t.Fatal("five-byte fragments alone admitted a six-byte candidate")
			}
			withMatch := NewRetainedByteGramFilter(RetainedByteGramsThroughSix)
			for _, line := range decoys {
				withMatch.AddLine([]byte(line))
			}
			withMatch.AddLine([]byte("incident=" + tc.literal))
			if !withMatch.MayContain(probes) {
				t.Fatal("filter rejected the complete match")
			}
		})
	}
}

func TestRetainedByteGramByteSemantics(t *testing.T) {
	lines := []string{"abcde", "f \x00 café \xff", "XYZ\x00"}
	filter := NewRetainedByteGramFilter(RetainedByteGramsThroughNine)
	for _, line := range lines {
		filter.AddLine([]byte(line))
	}
	for _, line := range lines {
		for i := range len(line) {
			for j := i; j <= len(line); j++ {
				literal := line[i:j]
				probes := PrepareRetainedByteGramProbes(nil, literal)
				if int(probes.Count()) != RetainedByteGramProbeCount(literal) || !filter.MayContain(probes) {
					t.Fatalf("filter rejected byte substring %q", literal)
				}
				if len(literal) <= 5 && !slices.Equal(probes.short, AppendByteGramProbes(nil, literal)) {
					t.Fatalf("retained and in-memory probes differ for %q", literal)
				}
			}
		}
	}
	for _, literal := range []string{"abcdef", " CAFÉ", "café \xfe", "xyz\x00"} {
		if filter.MayContain(PrepareRetainedByteGramProbes(nil, literal)) {
			t.Fatalf("filter admitted %q", literal)
		}
	}
}

func TestRetainedByteGramLongLiteralSampling(t *testing.T) {
	literal := "ABCDEFGH" + strings.Repeat("1234", 144) + "STUVWXYZ"
	var buffer [MaxRetainedByteGramProbes]uint64
	got := PrepareRetainedByteGramProbes(buffer[:], literal)
	if got.Count() != MaxRetainedByteGramProbes || RetainedByteGramProbeCount(literal) != MaxRetainedByteGramProbes ||
		&got.short[0] != &buffer[0] || &got.seven[0] != &buffer[MaxByteGramProbes] ||
		&got.eight[0] != &buffer[2*MaxByteGramProbes] || &got.nine[0] != &buffer[3*MaxByteGramProbes] {
		t.Fatal("long literal exceeded the bounded scratch")
	}
	for _, tc := range []struct {
		width  int
		region func(RetainedByteGramProbes) []uint64
	}{
		{sixGramSize, func(p RetainedByteGramProbes) []uint64 { return p.short }},
		{sevenGramSize, func(p RetainedByteGramProbes) []uint64 { return p.seven }},
		{eightGramSize, func(p RetainedByteGramProbes) []uint64 { return p.eight }},
		{nineGramSize, func(p RetainedByteGramProbes) []uint64 { return p.nine }},
	} {
		probes := tc.region(got)
		for i := range sampledGrams {
			start := i * (len(literal) - tc.width) / (sampledGrams - 1)
			end := start + tc.width
			want := tc.region(PrepareRetainedByteGramProbes(nil, literal[start:end]))
			if !slices.Equal(probes[i*gramHashes:(i+1)*gramHashes], want) {
				t.Fatalf("sample %d does not cover bytes [%d,%d)", i, start, end)
			}
		}
	}
	filter := NewRetainedByteGramFilter(RetainedByteGramsThroughNine)
	filter.AddLine([]byte(literal))
	if !filter.MayContain(got) {
		t.Fatal("filter rejected a long literal")
	}
}

func TestRetainedSevenByteGramFilter(t *testing.T) {
	full := NewRetainedByteGramFilter(RetainedByteGramsThroughSeven)
	short := NewRetainedByteGramFilter(RetainedByteGramsThroughSix)
	var unavailable RetainedByteGramFilter
	decoys := []string{"E7142A-cancel", "F7142AX-retry", "E7142B-cancel", "F7142BX-retry"}
	for _, line := range decoys {
		full.AddLine([]byte(line))
		short.AddLine([]byte(line))
	}
	for _, literal := range []string{"E7142AX", "E7142BX", "E7142AX-retry", "E7142BX-retry"} {
		t.Run(literal, func(t *testing.T) {
			for i := 0; i+sixGramSize <= len(literal); i++ {
				fragment := literal[i : i+sixGramSize]
				if !slices.ContainsFunc(decoys, func(line string) bool { return strings.Contains(line, fragment) }) ||
					!full.MayContain(PrepareRetainedByteGramProbes(nil, fragment)) {
					t.Fatalf("decoys lack six-byte fragment %q", fragment)
				}
			}
			probes := PrepareRetainedByteGramProbes(nil, literal)
			if full.MayContain(probes) || !short.MayContain(probes) || !unavailable.MayContain(probes) {
				t.Fatal("seven-byte pruning or exact fallback failed")
			}
			match := NewRetainedByteGramFilter(RetainedByteGramsThroughSeven)
			match.AddLine([]byte("incident=" + literal))
			if !match.MayContain(probes) {
				t.Fatal("filter rejected the exact match")
			}
		})
	}
	if full.BitmapBytes() != 8<<10 ||
		short.BitmapBytes() != ByteGramFilterBytes || unavailable.BitmapBytes() != 0 {
		t.Fatal("bitmap backing was miscounted")
	}
	// Two complete seven-byte windows in separate lines admit an exact
	// scan, even though their eight-byte concatenation never occurs.
	full.AddLine([]byte("needle7"))
	full.AddLine([]byte("eedle7!"))
	if !full.MayContain(PrepareRetainedByteGramProbes(nil, "needle7!")) {
		t.Fatal("separate matching windows must allow exact verification")
	}
}

func TestRetainedEightByteGramFilter(t *testing.T) {
	for _, tc := range []struct {
		literal string
		probes  int
	}{
		{"E7142AX9", 18},
		{"E7142BX9", 18},
		{"E7142AX9-retry", 90},
		{"E7142BX9-retry", 90},
		{"\x00\xff\x80\xfe\x01\x02\x03\xff", 18},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			probes := PrepareRetainedByteGramProbes(make([]uint64, 2), tc.literal)
			if count := RetainedByteGramProbeCount(tc.literal); int(probes.Count()) != tc.probes || count != tc.probes {
				t.Fatalf("prepared %d probes, counted %d, want %d", probes.Count(), count, tc.probes)
			}
			for _, tier := range []struct {
				value RetainedByteGramTier
				bytes int
			}{
				{RetainedByteGramsNone, 0},
				{RetainedByteGramsThroughSix, 4 << 10},
				{RetainedByteGramsThroughSeven, 8 << 10},
				{RetainedByteGramsThroughEight, 12 << 10},
				{RetainedByteGramsThroughNine, 16 << 10},
			} {
				filter := NewRetainedByteGramFilter(tier.value)
				if size := filter.BitmapBytes(); size != tier.bytes || tier.value.BitmapBytes() != tier.bytes {
					t.Fatalf("tier %d has %d bytes and requires %d, want %d", tier.value, size, tier.value.BitmapBytes(), tier.bytes)
				}
				for i := 0; i+sevenGramSize <= len(tc.literal); i++ {
					fragment := tc.literal[i : i+sevenGramSize]
					filter.AddLine([]byte(fragment))
					if !filter.MayContain(PrepareRetainedByteGramProbes(nil, fragment)) {
						t.Fatalf("tier %d rejected seven-byte fragment %q", tier.value, fragment)
					}
				}
				if filter.MayContain(probes) != (tier.value < RetainedByteGramsThroughEight) {
					t.Fatalf("tier %d handled the separated windows of %q incorrectly", tier.value, tc.literal)
				}
				filter.AddLine([]byte("prefix " + tc.literal + " suffix"))
				if !filter.MayContain(probes) {
					t.Fatalf("tier %d rejected the full literal %q", tier.value, tc.literal)
				}
			}
		})
	}
}

func TestRetainedNineByteGramFilter(t *testing.T) {
	for _, tc := range []struct {
		literal string
		count   int
	}{
		{"E7142AX9Q", 30},
		{"E7142BX9Q-retry", 102},
		{"\x00\xff\x80\xfe\x01\x02\x03\xff\x00", 30},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			var buffer [MaxRetainedByteGramProbes]uint64
			probes := PrepareRetainedByteGramProbes(buffer[:], tc.literal)
			if count := RetainedByteGramProbeCount(tc.literal); count != tc.count || probes.Count() != uint64(tc.count) {
				t.Fatalf("counted %d and prepared %d probes, want %d", count, probes.Count(), tc.count)
			}
			eight := NewRetainedByteGramFilter(RetainedByteGramsThroughEight)
			nine := NewRetainedByteGramFilter(RetainedByteGramsThroughNine)
			for i := 0; i+eightGramSize <= len(tc.literal); i++ {
				fragment := tc.literal[i : i+eightGramSize]
				eight.AddLine([]byte(fragment))
				nine.AddLine([]byte(fragment))
				if !nine.MayContain(PrepareRetainedByteGramProbes(nil, fragment)) {
					t.Fatalf("rejected complete eight-byte fragment %q", fragment)
				}
			}
			if !eight.MayContain(probes) || nine.MayContain(probes) {
				t.Fatal("eight-byte fragments in separate lines failed to distinguish the tiers")
			}
			// Change each byte in turn so a hash that drops any one of the
			// nine bytes fails this check. Test the ninth byte even when zero.
			window := tc.literal[:nineGramSize]
			for i := range len(window) {
				variant := []byte(window)
				variant[i] ^= 0x40
				if slices.Equal(PrepareRetainedByteGramProbes(nil, window).nine, PrepareRetainedByteGramProbes(nil, string(variant)).nine) {
					t.Fatalf("changing byte %d did not change the nine-byte probe", i)
				}
			}
			nine.AddLine([]byte("preamble " + tc.literal + " end"))
			if !nine.MayContain(probes) {
				t.Fatal("rejected an exact match")
			}
		})
	}
}
