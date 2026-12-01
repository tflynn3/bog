package history

import (
	"errors"
	"fmt"
	"math/bits"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

func TestPackedRetainedLongLiteralRanges(t *testing.T) {
	const hit = "req-6429c0daef0c7e98126b"
	const miss = "lease b8fcebc1 expired fca98572"
	const falsePositive = "only fragments stay here"
	rows := make([]checkpoint.BlockRow, 864)
	for i := range rows {
		line := fmt.Sprintf("request %06d worker=%d%s | %s | %s | %s | %s", i, i%16,
			strings.Repeat(" peer=198.51.100.78 status=503", 24), hit[:18], hit[10:], miss[:18], miss[10:])
		switch i {
		case 100, 720:
			line += " | café " + hit + " "
		case 500:
			// Every 22-byte window occurs independently in this range.
			for j := 0; j+store.LongByteGramSize <= len(falsePositive); j++ {
				line += " | " + falsePositive[j:j+store.LongByteGramSize]
			}
		}
		rows[i] = row(epoch.Add(time.Duration(i/4)*time.Millisecond), uint64(i), line)
	}
	dir, _ := compressedSearchFixture(t, rows, checkpoint.NewPackedPublisher)
	var catalog Catalog
	cleanup(t, catalog.Close)
	ctx := t.Context()
	started := time.Now()
	info, err := catalog.Replace(ctx, dir)
	requireOK(t, err)
	g := catalog.current
	if info.PackedRows != uint64(len(rows)) || len(g.segments) != 1 {
		t.Fatalf("want a single packed segment, got %+v", info)
	}
	t.Logf("validated and indexed %d packed rows in %v", len(rows), time.Since(started))
	r, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, r.Close)
	s := &g.segments[0]
	if len(s.search) < 8 {
		t.Fatalf("fixture only has %d search ranges", len(s.search))
	}

	for _, tc := range []struct {
		literal    string
		candidates int
		want       []checkpoint.BlockRow
	}{
		{hit, 2, []checkpoint.BlockRow{rows[100], rows[720]}},
		{miss, 0, nil},
		{falsePositive, 1, nil},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			probes := searchProbes{
				short: store.PrepareRetainedByteGramProbes(nil, tc.literal),
				long:  store.AppendLongByteGramProbes(nil, tc.literal),
			}
			var short, combined, shortRestarts, combinedRestarts int
			for i := range s.search {
				summary := &s.search[i]
				if summary.long == nil {
					t.Fatal("fixture range lacks long backing")
				}
				if summary.filter.MayContain(probes.short) {
					short++
					shortRestarts += countRangeRestarts(t, s, g, i)
				}
				mayContain, err := summary.mayContain(probes, nil)
				requireOK(t, err)
				if mayContain {
					combined++
					combinedRestarts += countRangeRestarts(t, s, g, i)
				}
			}
			if combined != tc.candidates || tc.literal != falsePositive && short != len(s.search) {
				t.Fatalf("short/combined summaries select %d/%d of %d ranges, want %d combined", short, combined, len(s.search), tc.candidates)
			}
			t.Logf("short/combined: %d/%d candidate ranges and %d/%d restart decodes when scanning each candidate range",
				short, combined, shortRestarts, combinedRestarts)
			q := all
			q.Contains = tc.literal
			checkRetainedSearchRows(t, r, q, tc.want)
		})
	}

	// This miss spends work preparing and testing 22-byte probes, without
	// reaching short tests or row headers in any range.
	q := all
	q.Contains = miss
	probeWork := uint64(store.RetainedByteGramProbeCount(miss)) + store.LongByteGramPreparationWork(miss)
	seekWork := uint64(1 + bits.Len(uint(len(s.points))) + bits.Len(uint(len(s.search))))
	rangeWork := uint64(2 + store.LongByteGramProbeCount(miss))
	exact := probeWork + seekWork + uint64(len(s.search))*rangeWork
	visit := func(checkpoint.BlockRow) error { return errors.New("unexpected match") }
	if err := r.ScanWithWork(ctx, q, visit, store.NewQueryWork(ctx, exact-1)); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("long miss with one unit short: %v", err)
	}
	work := store.NewQueryWork(ctx, exact)
	requireOK(t, r.ScanWithWork(ctx, q, visit, work))
	if err := work.Charge(1); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("long miss left uncharged work: %v", err)
	}
}

func countRangeRestarts(t *testing.T, s *segment, g *generation, i int) int {
	t.Helper()
	source := segmentSource{seg: s, dir: g.dir}
	cur := s.block.Cursor(&source, s.search[i].position)
	var scratch checkpoint.BlockScratch
	var restarts int
	var lastOffset int64 = -1
	for !cur.AtEnd() && (i+1 == len(s.search) || cur.Position() != s.search[i+1].position) {
		offset, _ := cur.Position().Coordinates()
		if int64(offset) != lastOffset {
			restarts++
			lastOffset = int64(offset)
		}
		_, err := cur.Next(&scratch)
		requireOK(t, err)
	}
	return restarts
}

func TestRetainedLongRangeBudgetFallback(t *testing.T) {
	const literal = "req-6429c0daef0c7e98126b"
	decoy := literal[:18] + " | " + literal[10:]
	line := []byte(decoy + strings.Repeat(" ", searchRangeBytes-len(decoy)))
	info := checkpoint.BlockInfo{DecodedSize: 6 * len(line), Rows: 6}
	budget := 3 * store.ByteGramFilterBytes
	b := newSearchRangeBuilder(info, budget)
	probes := searchProbes{
		short: store.PrepareRetainedByteGramProbes(nil, literal),
		long:  store.AppendLongByteGramProbes(nil, literal),
	}
	for i := range info.Rows {
		b.add(Position{Ordinal: uint64(i)}, checkpoint.BlockPosition{}, line)
	}
	if len(b.ranges) != 3 {
		t.Fatalf("built %d ranges, want 3", len(b.ranges))
	}
	for i, summary := range b.ranges {
		wantFallback := i != 0
		if (summary.long == nil) != wantFallback || !summary.filter.MayContain(probes.short) {
			t.Fatalf("range %d did not retain the expected coverage", i)
		}
		got, err := summary.mayContain(probes, nil)
		requireOK(t, err)
		if got != wantFallback {
			t.Fatalf("range %d candidate = %t, want %t", i, got, wantFallback)
		}
	}
	if b.longLeft != 0 {
		t.Fatal("fixture did not exhaust long summary backing")
	}
}
