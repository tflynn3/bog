package store

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"unsafe"
)

func TestLongByteGramRollingWindows(t *testing.T) {
	rng := rand.New(rand.NewPCG(22, 62))
	for _, length := range []int{0, 1, 21, 22, 23, 43, 54, 513, 4096} {
		line := make([]byte, length)
		for i := range line {
			line[i] = byte(rng.Uint32())
		}
		var got, want LongByteGramFilter
		got.AddLine(line)
		for i := 0; i+LongByteGramSize <= len(line); i++ {
			window := string(line[i : i+LongByteGramSize])
			want.add(longGram(window))
			if !got.MayContain(AppendLongByteGramProbes(nil, window)) {
				t.Fatalf("line length %d, rejected window at %d: %q", length, i, window)
			}
		}
		if got != want {
			t.Fatalf("line length %d: rolling summary differs from independent windows", length)
		}
	}
}

func TestLongByteGramLineBoundaries(t *testing.T) {
	const literal = "café req-6429c0daef0c7e98126b "
	var filter LongByteGramFilter
	filter.AddLine([]byte("before " + literal[:18]))
	filter.AddLine([]byte(literal[10:] + " after"))
	probes := AppendLongByteGramProbes(nil, literal)
	if filter.MayContain(probes) {
		t.Fatal("split decoys satisfied the long windows")
	}
	filter.AddLine([]byte("before " + literal + " after"))
	if !filter.MayContain(probes) {
		t.Fatal("complete raw line was rejected")
	}
	if filter.MayContain(AppendLongByteGramProbes(nil, "CAFÉ"+literal[len("café"):])) {
		t.Fatal("case mismatch was accepted")
	}
	if !filter.MayContain(nil) || !(*LongByteGramFilter)(nil).MayContain(probes) {
		t.Fatal("empty probes or absent filter rejected the scan")
	}
}

func TestLongByteGramBoundedProbes(t *testing.T) {
	var buffer [MaxLongByteGramProbes]uint64
	for _, length := range []int{0, 21, 22, 23, 52, 53, 54, 1 << 20} {
		literal := strings.Repeat("abcdefghij", length/10) + strings.Repeat("z", length%10)
		probes := AppendLongByteGramProbes(buffer[:0], literal)
		count := LongByteGramProbeCount(literal)
		if len(probes) != count || count > len(buffer) || count != 0 && &probes[0] != &buffer[0] {
			t.Fatalf("length %d uses %d probes, want %d in fixed scratch", length, len(probes), count)
		}
		wantWork := uint64(count/longGramHashes) * (LongByteGramSize + longGramHashes)
		if got := LongByteGramPreparationWork(literal); got != wantWork {
			t.Fatalf("length %d charges %d prep units, want %d", length, got, wantWork)
		}
		for i := range count / longGramHashes {
			start := i * (length - LongByteGramSize) / max(1, count/longGramHashes-1)
			window := literal[start : start+LongByteGramSize]
			if !slices.Equal(probes[longGramHashes*i:longGramHashes*(i+1)], AppendLongByteGramProbes(nil, window)) {
				t.Fatalf("length %d, probe %d did not cover window at %d", length, i, start)
			}
		}
	}
	if got := unsafe.Sizeof(LongByteGramFilter{}); got != LongByteGramFilterBytes {
		t.Fatalf("filter backing %d bytes, want %d", got, LongByteGramFilterBytes)
	}
}
