package store

import (
	"slices"
	"strings"
	"testing"
)

func TestByteGramFilter(t *testing.T) {
	const line = "prefix café/blue [.*] suffix"
	var filter ByteGramFilter
	filter.AddLine([]byte(line))
	filter.AddLine([]byte("abcd"))
	filter.AddLine([]byte("wxyz"))
	for _, tc := range []struct {
		literal string
		want    bool
	}{
		{"", true},
		{"é/", true}, // Three UTF-8 bytes cannot produce a gram.
		{"café/blue", true},
		{"[.*]", true},
		{"suffix", true},
		{"CAFÉ/blue", false},
		{"cdwx", false}, // This gram would cross a row boundary.
	} {
		t.Run(tc.literal, func(t *testing.T) {
			var buffer [MaxByteGramProbes]uint64
			probes := AppendByteGramProbes(buffer[:0], tc.literal)
			if len(probes) != ByteGramProbeCount(tc.literal) {
				t.Fatalf("probe count = %d, want %d", len(probes), ByteGramProbeCount(tc.literal))
			}
			if got := filter.MayContain(probes); got != tc.want {
				t.Fatalf("MayContain(%q) = %t, want %t", tc.literal, got, tc.want)
			}
		})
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
