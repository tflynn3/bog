package history

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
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
			pages, err := rawPagesInRange(seg.search[0].pages, tc.lower, tc.strict, tc.end, nil)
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

func TestRawPagePostingsSelectRowsWithoutInflation(t *testing.T) {
	seg, _ := rawPageFixture(t)
	p := seg.search[0].pages[0]
	if got, want := p.postings.candidates(rawPageRowMask(p.rows), rawPageQueryGrams(rawPageTestLiteral)), uint32(1)<<(rawPageRows-1); got != want {
		t.Fatalf("postings selected %032b, want %032b", got, want)
	}
	// The range summary sees the literal in another page. The current
	// page's postings must rule it out without touching the invalid frame.
	literal := strings.ToUpper(rawPageTestLiteral)
	probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, literal)}
	possible, err := seg.search[0].mayContain(probes, nil)
	requireRawPageOK(t, err)
	if !possible {
		t.Fatal("range summary did not admit the literal from the neighboring page")
	}
	p.data = []byte{1}
	scratch := new(rawPageScratch)
	defer func() {
		if scratch.decoder != nil {
			scratch.decoder.Close()
		}
	}()
	err = scanRawPages(t.Context(), seg, []rawPage{p}, scratch, Position{Time: epoch}, false,
		epoch.Add(time.Second), []byte(literal), probes, rawPageQueryGrams(literal), nil,
		func(checkpoint.BlockRow) error {
			t.Fatal("postings let an absent literal reach the visitor")
			return nil
		})
	requireRawPageOK(t, err)
	if scratch.decoder != nil {
		t.Fatal("the raw page was inflated")
	}
}

func TestRawPageSeekSkipsTiedPagesByOrdinal(t *testing.T) {
	const budget = 96 << 10
	b := rawPageBuilder{left: budget}
	defer func() {
		if b.encoder != nil {
			requireRawPageOK(t, b.encoder.Close())
		}
	}()
	ranges := []searchRange{{filter: store.NewRetainedByteGramFilter(store.RetainedByteGramsThroughNine)}}
	for i := range 3 * rawPageRows {
		requireRawPageOK(t, b.add(0, Position{Time: epoch, Ordinal: uint64(2 * i)}, []byte(" tied café record ")))
	}
	requireRawPageOK(t, b.finish(ranges, budget))
	pages := ranges[0].pages
	if len(pages) != 3 {
		t.Fatalf("got %d pages, want 3", len(pages))
	}
	for _, tc := range []struct {
		name   string
		lower  Position
		strict bool
		end    time.Time
		first  int
		count  int
	}{
		{"inclusive tie", pages[0].hi, false, epoch.Add(time.Second), 0, 3},
		{"exclusive tie", pages[0].hi, true, epoch.Add(time.Second), 1, 2},
		{"ordinal gap", Position{epoch, pages[1].hi.Ordinal + 1}, false, epoch.Add(time.Second), 2, 1},
		{"past the last page", pages[2].hi, true, epoch.Add(time.Second), 3, 0},
		{"exclusive end", Position{Time: epoch.Add(-time.Second)}, false, epoch, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rawPagesInRange(pages, tc.lower, tc.strict, tc.end, store.NewQueryWork(t.Context(), 8))
			requireRawPageOK(t, err)
			if len(got) != tc.count || len(got) != 0 && &got[0] != &pages[tc.first] {
				t.Fatalf("seek from %+v, strict=%t, got %d pages, want %d from page %d", tc.lower, tc.strict, len(got), tc.count, tc.first)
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

func TestRawSearchPagesCheckSegmentIdentity(t *testing.T) {
	seg, rows := rawPageFixture(t)
	seg.name, seg.lo, seg.hi = "segment", rows[0].Row.TS, rows[len(rows)-1].Row.TS
	dir, err := os.Open(t.TempDir())
	requireRawPageOK(t, err)
	t.Cleanup(func() { requireRawPageOK(t, dir.Close()) })
	path := filepath.Join(dir.Name(), seg.name)
	requireRawPageOK(t, os.WriteFile(path, []byte("verified"), 0600))
	seg.stat, err = os.Stat(path)
	requireRawPageOK(t, err)
	requireRawPageOK(t, os.Rename(path, path+".old"))
	requireRawPageOK(t, os.WriteFile(path, []byte("replaced"), 0600))

	g := generation{dir: dir, segments: []segment{*seg}, info: Generation{ArchiveCount: 1}}
	used, err := g.tryRawPages(t.Context(), Position{Time: epoch}, false, epoch.Add(time.Millisecond), "", nil,
		func(checkpoint.BlockRow) error {
			t.Fatal("raw page from a replaced segment reached the visitor")
			return nil
		})
	if !used || !errors.Is(err, ErrIntegrity) {
		t.Fatalf("fast path used = %t, error = %v, want segment integrity error", used, err)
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
	budget := uint64(1 + (len(p.data)+p.size+15)/16 + bits.Len(uint(p.rows)) + 1 + len(want.Row.Line))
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
	boundary := rows[rawPageRows-1]
	windowEnd := rows[rawPageRows+2].Row.TS
	for _, tc := range []struct {
		name, literal string
		lower         Position
		strict        bool
		end           time.Time
	}{
		{"four rows across pages", "", Position{Time: rows[rawPageRows-2].Row.TS}, false, windowEnd},
		{"resume after tied page", "", Position{boundary.Row.TS, boundary.Ordinal}, true, windowEnd},
		{rawPageTestLiteral, rawPageTestLiteral, Position{Time: epoch}, false, epoch.Add(time.Second)},
		{"café Worker RETRY", "café Worker RETRY", Position{Time: epoch}, false, epoch.Add(time.Second)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			pages, err := rawPagesInRange(seg.search[0].pages, tc.lower, tc.strict, tc.end, nil)
			requireRawPageOK(b, err)
			probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, tc.literal)}
			signature := rawPageQueryGrams(tc.literal)
			scratch := new(rawPageScratch)
			defer func() {
				if scratch.decoder != nil {
					scratch.decoder.Close()
				}
			}()
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				err := scanRawPages(ctx, seg, pages, scratch, tc.lower, tc.strict, tc.end, []byte(tc.literal), probes, signature, nil,
					func(checkpoint.BlockRow) error { return nil })
				requireRawPageOK(b, err)
			}
		})
	}
}
