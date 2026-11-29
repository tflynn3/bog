package store

import (
	"slices"
	"strings"
	"testing"
	"unsafe"
)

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
		{"café/blue", 21, true},
		{"[.*]", 3, true},
		{"suffix", 9, true},
		{"CAFÉ/blue", 21, false},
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

func TestByteGramFilterSize(t *testing.T) {
	if size := unsafe.Sizeof(ByteGramFilter{}); size != 4<<10 {
		t.Fatalf("filter size = %d bytes, want 4 KiB", size)
	}
}

func TestByteGramProbesSampleLongLiterals(t *testing.T) {
	literal := "ABCD" + strings.Repeat("1234", 144) + "WXYZ"
	probes := AppendByteGramProbes(nil, literal)
	if len(probes) != MaxByteGramProbes {
		t.Fatalf("probe count for long literal = %d, want %d", len(probes), MaxByteGramProbes)
	}
	if first := AppendByteGramProbes(nil, "ABCD"); !slices.Equal(probes[:len(first)], first) {
		t.Fatal("sampling missed the first gram")
	}
	if last := AppendByteGramProbes(nil, "WXYZ"); !slices.Equal(probes[len(probes)-len(last):], last) {
		t.Fatal("sampling missed the last gram")
	}
	var filter ByteGramFilter
	filter.AddLine([]byte("prefix " + literal + " suffix"))
	if !filter.MayContain(probes) {
		t.Fatal("filter rejected a long substring")
	}
}
