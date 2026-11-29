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
	for _, tc := range []struct {
		literal string
		probes  int
		want    bool
	}{
		{"", 0, true},
		{"é", 0, true},
		{"é/", 3, true},
		{"€", 3, true},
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
