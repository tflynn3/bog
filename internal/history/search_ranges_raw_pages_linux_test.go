package history

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

const rawPageTestLiteral = "café Worker retry"
const rawPageTestDecoy = "worker Retry after cooldown"

func rawPageFixture(t testing.TB) (*segment, []checkpoint.BlockRow) {
	t.Helper()
	const budget = 96 << 10
	builder := rawPageBuilder{left: budget}
	defer func() {
		if builder.encoder != nil {
			requireRawPageOK(t, builder.encoder.Close())
		}
	}()
	ranges := make([]searchRange, 2)
	for i := range ranges {
		ranges[i].filter = store.NewRetainedByteGramFilter(store.RetainedByteGramsThroughNine)
	}
	rows := make([]checkpoint.BlockRow, 4*rawPageRows)
	for i := range rows {
		instant := epoch.Add(time.Duration(i/2) * time.Millisecond)
		if i == rawPageRows {
			instant = rows[i-1].Row.TS // Tie across the page boundary.
		}
		line := fmt.Sprintf("worker=%d status=idle", i%11)
		switch i {
		case rawPageRows - 1, rawPageRows, 3 * rawPageRows, len(rows) - 1:
			line = " " + rawPageTestLiteral + " "
		case rawPageRows + 1:
			line = " " + strings.ToUpper(rawPageTestLiteral) + " "
		case 2*rawPageRows + 7:
			// All query grams are present in the same row, but not the
			// complete literal. Both levels of pruning must keep the row
			// for exact verification.
			for j := 0; j+rawIndexWindow <= len(rawPageTestDecoy); j++ {
				line += "|" + rawPageTestDecoy[j:j+rawIndexWindow]
			}
		}
		key := Position{Time: instant, Ordinal: uint64(i)}
		rows[i] = row(instant, key.Ordinal, line)
		id := i / (2 * rawPageRows)
		ranges[id].filter.AddLine([]byte(line))
		requireRawPageOK(t, builder.add(id, key, []byte(line)))
	}
	requireRawPageOK(t, builder.finish(ranges, budget))
	if len(ranges[0].pages) != 4 {
		t.Fatalf("got %d pages, want four complete pages", len(ranges[0].pages))
	}
	return &segment{search: ranges}, rows
}

func requireRawPageOK(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestRawSearchPages(t *testing.T) {
	seg, rows := rawPageFixture(t)
	tie := rows[rawPageRows-1].Row.TS
	for _, tc := range []struct {
		name, literal string
		lower         Position
		strict        bool
		end           time.Time
	}{
		{"half open window", "", Position{Time: tie}, false, rows[rawPageRows+1].Row.TS},
		{"resume tie", rawPageTestLiteral, Position{tie, rawPageRows - 1}, true, rows[len(rows)-1].Row.TS},
		{"rare text", rawPageTestLiteral, Position{Time: epoch}, false, epoch.Add(time.Second)},
		{"case", "CAFÉ WORKER RETRY", Position{Time: epoch}, false, epoch.Add(time.Second)},
		{"miss", "café Worker RETRY", Position{Time: epoch}, false, epoch.Add(time.Second)},
		{"false positive", rawPageTestDecoy, Position{Time: epoch}, false, epoch.Add(time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var want []checkpoint.BlockRow
			for _, row := range rows {
				key := Position{row.Row.TS, row.Ordinal}
				if !key.less(tc.lower) && (!tc.strict || key != tc.lower) && key.Time.Before(tc.end) &&
					strings.Contains(row.Row.Line, tc.literal) {
					want = append(want, row)
				}
			}
			pages, err := rawPagesInRange(seg.search[0].pages, tc.lower.Time, tc.end, nil)
			requireRawPageOK(t, err)
			probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, tc.literal)}
			signature := rawPageQueryGrams(tc.literal)
			scratch := new(rawPageScratch)
			defer func() {
				if scratch.decoder != nil {
					scratch.decoder.Close()
				}
			}()
			scan := func(work *store.QueryWork, visit func(checkpoint.BlockRow) error) error {
				return scanRawPages(t.Context(), seg, pages, scratch, tc.lower, tc.strict, tc.end,
					[]byte(tc.literal), probes, signature, work, visit)
			}
			const budget = 8 << 10
			work := store.NewQueryWork(t.Context(), budget)
			var got []checkpoint.BlockRow
			requireRawPageOK(t, scan(work, func(row checkpoint.BlockRow) error {
				got = append(got, row)
				return nil
			}))
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
			used := retainedSearchWorkUsed(t, work, budget)
			err = scan(store.NewQueryWork(t.Context(), used-1), func(checkpoint.BlockRow) error { return nil })
			if !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("scan below measured budget = %v", err)
			}
		})
	}
}

func TestRawSearchPagesDiscardIncompleteCoverage(t *testing.T) {
	for _, tc := range []struct {
		name         string
		budget, size int
	}{
		{"budget", 512, 980},
		{"oversized row", 1 << 20, rawPageBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := rawPageBuilder{left: tc.budget}
			defer func() {
				if b.encoder != nil {
					requireRawPageOK(t, b.encoder.Close())
				}
			}()
			ranges := []searchRange{{filter: store.NewRetainedByteGramFilter(store.RetainedByteGramsThroughNine)}}
			requireRawPageOK(t, b.add(0, Position{Time: epoch}, []byte("first")))
			line := []byte(strings.Repeat("x", tc.size))
			for i := 1; i <= rawPageRows; i++ {
				requireRawPageOK(t, b.add(0, Position{Time: epoch, Ordinal: uint64(i)}, line))
			}
			requireRawPageOK(t, b.finish(ranges, tc.budget))
			if len(ranges[0].pages) != 0 {
				t.Fatal("incomplete pages installed")
			}
		})
	}
}

func TestRawSearchPagesDeclineUnsuitableScans(t *testing.T) {
	first, rows := rawPageFixture(t)
	first.lo, first.hi = rows[0].Row.TS, rows[len(rows)-1].Row.TS
	next := *first
	for _, tc := range []struct {
		name     string
		segments []segment
		literal  string
	}{
		{"uncovered segment", []segment{*first, {lo: first.hi.Add(time.Nanosecond), hi: first.hi.Add(time.Millisecond)}}, rawPageTestLiteral},
		{"tied segments", []segment{*first, next}, rawPageTestLiteral},
		{"short literal", []segment{*first}, "café"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := generation{segments: tc.segments, info: Generation{ArchiveCount: uint64(len(tc.segments))}}
			used, err := g.tryRawPages(t.Context(), Position{Time: epoch}, false, epoch.Add(time.Second), tc.literal, nil,
				func(checkpoint.BlockRow) error {
					t.Fatal("incomplete page plan visited a row before falling back")
					return nil
				})
			if err != nil || used {
				t.Fatalf("fast path used = %t, error = %v, want fallback", used, err)
			}
		})
	}
}

func TestRawSearchPageSeekWideTimestamps(t *testing.T) {
	for _, year := range []int{1, 2026, 9998} {
		t.Run(fmt.Sprint(year), func(t *testing.T) {
			t.Parallel()
			at := time.Date(year, 1, 1, 0, 0, 0, 999999999, time.UTC)
			tie := at.Add(time.Nanosecond)
			later := tie.Add(time.Nanosecond)
			rows := []checkpoint.BlockRow{
				row(at, 9, ""),
				row(tie, 0, " exact café "),
				row(tie, 3, " exact café "),
				row(tie, 4, ""),
				row(later, 1, "exclusive"),
			}
			builder := rawPageBuilder{left: 16 << 10}
			defer func() {
				if builder.encoder != nil {
					requireRawPageOK(t, builder.encoder.Close())
				}
			}()
			for _, row := range rows {
				requireRawPageOK(t, builder.add(0, Position{row.Row.TS, row.Ordinal}, []byte(row.Row.Line)))
			}
			requireRawPageOK(t, builder.flush())
			scratch := new(rawPageScratch)
			defer func() {
				if scratch.decoder != nil {
					scratch.decoder.Close()
				}
			}()
			var held []checkpoint.BlockRow
			scan := func(lower Position, strict bool, end time.Time) []checkpoint.BlockRow {
				t.Helper()
				var got []checkpoint.BlockRow
				requireRawPageOK(t, scanRawPages(t.Context(), &segment{}, builder.pages, scratch, lower, strict,
					end, nil, searchProbes{}, 0, nil, func(row checkpoint.BlockRow) error {
						got = append(got, row)
						return nil
					}))
				return got
			}
			for _, tc := range []struct {
				lower  Position
				strict bool
				end    time.Time
				want   []checkpoint.BlockRow
			}{
				{Position{at, 0}, false, later, rows[:4]},
				{Position{tie, 0}, false, later, rows[1:4]},
				{Position{tie, 0}, true, later, rows[2:4]},
				{Position{tie, 2}, true, later, rows[2:4]},
				{Position{tie, 4}, true, later, nil},
			} {
				got := scan(tc.lower, tc.strict, tc.end)
				if !slices.Equal(got, tc.want) {
					t.Fatalf("seek from %+v, strict=%t: got %v, want %v", tc.lower, tc.strict, got, tc.want)
				}
				if tc.lower.Time == at {
					held = got
				}
			}
			if !slices.Equal(held, rows[:4]) {
				t.Fatalf("decoder reuse changed visited rows: %v", held)
			}
		})
	}
}

func TestRawSearchPageSeekChargesOnlySelectedRows(t *testing.T) {
	seg, rows := rawPageFixture(t)
	pages := seg.search[0].pages
	p := &pages[len(pages)-1]
	want := rows[len(rows)-1]
	// This budget pays for page decoding, one binary seek, and one row.
	// It cannot walk the page's other records.
	budget := uint64(1 + (len(p.data)+p.size+15)/16 + bits.Len(uint(len(p.grams))) + 1 + len(want.Row.Line))
	scratch := new(rawPageScratch)
	defer func() {
		if scratch.decoder != nil {
			scratch.decoder.Close()
		}
	}()
	var got []checkpoint.BlockRow
	requireRawPageOK(t, scanRawPages(t.Context(), seg, pages[len(pages)-1:], scratch,
		Position{want.Row.TS, want.Ordinal - 1}, true, want.Row.TS.Add(time.Nanosecond), nil, searchProbes{}, 0,
		store.NewQueryWork(t.Context(), budget), func(row checkpoint.BlockRow) error {
			got = append(got, row)
			return nil
		}))
	if !slices.Equal(got, []checkpoint.BlockRow{want}) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func BenchmarkRawSearchPages(b *testing.B) {
	seg, rows := rawPageFixture(b)
	for _, literal := range []string{"", rawPageTestLiteral, "café Worker RETRY"} {
		name := literal
		lower, end := Position{Time: epoch}, epoch.Add(time.Second)
		if literal == "" {
			name = "four rows across pages"
			lower.Time = rows[rawPageRows-2].Row.TS
			end = rows[rawPageRows+2].Row.TS
		}
		b.Run(name, func(b *testing.B) {
			pages, err := rawPagesInRange(seg.search[0].pages, lower.Time, end, nil)
			requireRawPageOK(b, err)
			probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, literal)}
			signature := rawPageQueryGrams(literal)
			scratch := new(rawPageScratch)
			defer func() {
				if scratch.decoder != nil {
					scratch.decoder.Close()
				}
			}()
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				err := scanRawPages(ctx, seg, pages, scratch, lower, false, end, []byte(literal), probes, signature, nil,
					func(checkpoint.BlockRow) error { return nil })
				requireRawPageOK(b, err)
			}
		})
	}
}
