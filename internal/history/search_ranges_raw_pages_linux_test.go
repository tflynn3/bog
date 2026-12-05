package history

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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
			pages, _, err := rawPagesInRange(seg.search[0].pages, tc.lower, tc.strict, tc.end, math.MaxInt, nil)
			requireRawPageOK(t, err)
			probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, tc.literal)}
			signature := rawPageQueryGrams(tc.literal)
			scratch := new(rawPageScratch)
			defer scratch.release()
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
	p.data = append([]byte{1}, p.records().data...)
	scratch := new(rawPageScratch)
	defer scratch.release()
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

func TestRawPagePostingsCombineSparseAndDenseRows(t *testing.T) {
	signatures := []uint64{0, 1, 4, 5, ^uint64(0), ^uint64(1), ^uint64(4), ^uint64(5)}
	var postings rawPagePostings
	for i, signature := range signatures {
		postings.add(i, signature)
	}
	for _, needle := range signatures {
		var want uint32
		for i, signature := range signatures {
			if signature&needle == needle {
				want |= uint32(1) << i
			}
		}
		if got := postings.candidates(rawPageRowMask(len(signatures)), needle); got != want {
			t.Fatalf("needle %016x: posting mask %08b, want %08b", needle, got, want)
		}
	}
}

func TestRawPageWindowMasksBeforeInflation(t *testing.T) {
	seg, rows := rawPageFixture(t)
	p := seg.search[0].pages[0]
	p.data = append([]byte{1}, p.records().data...) // Invalid compressed original lines.
	literal := rawPageTestLiteral
	probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, literal)}
	scratch := new(rawPageScratch)
	defer scratch.release()
	scan := func(end time.Time) error {
		return scanRawPages(t.Context(), seg, []rawPage{p}, scratch, Position{Time: epoch}, false,
			end, []byte(literal), probes, rawPageQueryGrams(literal), nil,
			func(checkpoint.BlockRow) error { t.Fatal("invalid page reached visitor"); return nil })
	}
	tie := rows[rawPageRows-1].Row.TS
	requireRawPageOK(t, scan(tie))
	if scratch.decoder != nil {
		t.Fatal("a posting at the exclusive end triggered inflation")
	}
	if err := scan(tie.Add(time.Nanosecond)); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("scan with a candidate in range = %v, want integrity error", err)
	}
}

func TestRawPageAllowanceCompressesOriginalsWithoutChangingDirectory(t *testing.T) {
	for _, budget := range []int{12 << 10, 72 << 10} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			b := rawPageBuilder{left: budget}
			defer func() {
				if b.encoder != nil {
					requireRawPageOK(t, b.encoder.Close())
				}
			}()
			// The second case hits the actual bitmap allowance at finish,
			// even though the initial builder allowance could fit plain pages.
			ranges := []searchRange{{filter: store.NewRetainedByteGramFilter(store.RetainedByteGramsThroughSix)}}
			var want []checkpoint.BlockRow
			for i := range 8 * rawPageRows {
				line := strings.Repeat("shared café text ", 4) + strconv.Itoa(i)
				key := Position{epoch.Add(time.Duration(i) * time.Millisecond), uint64(i)}
				requireRawPageOK(t, b.add(0, key, []byte(line)))
				want = append(want, row(key.Time, key.Ordinal, line))
			}
			requireRawPageOK(t, b.finish(ranges, budget))
			pages := ranges[0].pages
			if len(pages) != 8 {
				t.Fatalf("got %d pages, want all eight", len(pages))
			}
			compressed, cost := 0, 0
			for i := range pages {
				p := &pages[i]
				if len(p.data)-len(p.records().data) != p.size {
					compressed++
				}
				cost += rawPageCost(len(p.data))
			}
			actual := rawPageBudgetFactor * ranges[0].filter.BitmapBytes()
			if compressed == 0 || cost > min(budget, actual) || cost != budget-b.left {
				t.Fatalf("compressed %d pages, charged %d bytes, want within %d", compressed, cost, min(budget, actual))
			}
			scratch := new(rawPageScratch)
			defer scratch.release()
			var got []checkpoint.BlockRow
			requireRawPageOK(t, scanRawPages(t.Context(), &segment{search: ranges}, pages, scratch, Position{Time: epoch},
				false, epoch.Add(time.Second), nil, searchProbes{}, 0, nil, func(row checkpoint.BlockRow) error {
					got = append(got, row)
					return nil
				}))
			if !slices.Equal(got, want) {
				t.Fatalf("scan returned %d rows with matching originals=%t", len(got), slices.Equal(got, want))
			}
		})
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
		limit  int
		wide   bool
	}{
		{"inclusive tie", pages[0].hi, false, epoch.Add(time.Second), 0, 3, 3, false},
		{"exclusive tie", pages[0].hi, true, epoch.Add(time.Second), 1, 2, 2, false},
		{"ordinal gap", Position{epoch, pages[1].hi.Ordinal + 1}, false, epoch.Add(time.Second), 2, 1, 1, false},
		{"past the last page", pages[2].hi, true, epoch.Add(time.Second), 3, 0, 0, false},
		{"exclusive end", Position{Time: epoch.Add(-time.Second)}, false, epoch, 0, 0, 0, false},
		{"wide", pages[0].hi, true, epoch.Add(time.Second), 0, 0, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, wide, err := rawPagesInRange(pages, tc.lower, tc.strict, tc.end, tc.limit, store.NewQueryWork(t.Context(), 8))
			requireRawPageOK(t, err)
			if wide != tc.wide || len(got) != tc.count || len(got) != 0 && &got[0] != &pages[tc.first] {
				t.Fatalf("seek got %d pages, wide=%t, want %d from page %d, wide=%t", len(got), wide, tc.count, tc.first, tc.wide)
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

func TestRawSearchPagesMergeOverlappingUnfilteredWindows(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	requireRawPageOK(t, err)
	t.Cleanup(func() { requireRawPageOK(t, dir.Close()) })
	tie := epoch.Add(time.Microsecond)
	end := tie.Add(time.Microsecond)
	inputs := [][]checkpoint.BlockRow{
		{row(epoch, 7, "early"), row(tie, 10, " café "), row(tie, 30, " café "), row(end, 50, "excluded")},
		{row(epoch, 8, "early"), row(tie, 15, "other original"), row(tie, 25, ""), row(end, 60, "excluded")},
	}
	g := generation{dir: dir, info: Generation{ArchiveCount: 2}}
	for i, input := range inputs {
		b := rawPageBuilder{left: 16 << 10}
		for _, item := range input {
			requireRawPageOK(t, b.add(0, Position{item.Row.TS, item.Ordinal}, []byte(item.Row.Line)))
		}
		requireRawPageOK(t, b.flush())
		name := fmt.Sprintf("segment-%d", i)
		path := filepath.Join(dir.Name(), name)
		requireRawPageOK(t, os.WriteFile(path, []byte(name), 0600))
		info, err := os.Stat(path)
		requireRawPageOK(t, err)
		g.segments = append(g.segments, segment{name: name, stat: info, lo: epoch, hi: end, search: []searchRange{{pages: b.pages}}})
	}
	const budget = 4096
	work := store.NewQueryWork(t.Context(), budget)
	var got []checkpoint.BlockRow
	lower := Position{tie, 10}
	used, err := g.tryRawPages(t.Context(), lower, true, end, "", work, func(item checkpoint.BlockRow) error {
		got = append(got, item)
		return nil
	})
	requireRawPageOK(t, err)
	want := []checkpoint.BlockRow{inputs[1][1], inputs[1][2], inputs[0][2]}
	if !used || !slices.Equal(got, want) {
		t.Fatalf("used = %t, rows = %v, want %v", used, got, want)
	}
	exact := retainedSearchWorkUsed(t, work, budget)
	used, err = g.tryRawPages(t.Context(), lower, true, end, "", store.NewQueryWork(t.Context(), exact-1),
		func(checkpoint.BlockRow) error {
			t.Fatal("merge visited a row before charging its comparisons")
			return nil
		})
	if !used || !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("used = %t, error = %v, want budget exhaustion", used, err)
	}
}

func TestRawSearchPagesMergeWithUncoveredRun(t *testing.T) {
	tie := epoch.Add(time.Microsecond)
	end := tie.Add(time.Microsecond)
	duplicate := strings.Repeat(" literal café payload ", 80)
	runs := [][]checkpoint.BlockRow{
		{row(epoch, 0, "first"), row(tie, 2, duplicate), row(tie, 5, duplicate), row(end, 7, duplicate)},
		{row(tie, 3, duplicate), row(tie, 6, "filtered out")},
		{row(tie, 1, duplicate), row(tie, 4, duplicate), row(end, 8, duplicate)},
	}
	dir, _ := segmentFixture(t, runs)
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(t.Context(), dir)
	requireRawPageOK(t, err)
	g := cat.current
	g.info.ArchiveCount = uint64(len(runs))
	for i, input := range runs[:2] {
		const budget = 1600
		builder := rawPageBuilder{left: budget}
		ranges := []searchRange{{filter: store.NewRetainedByteGramFilter(store.RetainedByteGramsThroughNine)}}
		for _, item := range input {
			ranges[0].filter.AddLine([]byte(item.Row.Line))
			requireRawPageOK(t, builder.add(0, Position{item.Row.TS, item.Ordinal}, []byte(item.Row.Line)))
		}
		requireRawPageOK(t, builder.finish(ranges, budget))
		if builder.encoder != nil {
			requireRawPageOK(t, builder.encoder.Close())
		}
		if len(ranges[0].pages) == 0 {
			t.Fatalf("run %d has no verified pages", i)
		}
		g.segments[i].search = ranges
		// A scan must use the covered pages even when another run
		// needs the original block.
		g.segments[i].block = checkpoint.BlockReader{}
	}
	lower := Position{tie, 1}
	for _, tc := range []struct {
		literal string
		want    []checkpoint.BlockRow
	}{
		{"literal café", []checkpoint.BlockRow{runs[0][1], runs[1][0], runs[2][1], runs[0][2]}},
		{"", []checkpoint.BlockRow{runs[0][1], runs[1][0], runs[2][1], runs[0][2], runs[1][1]}},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			q := Query{Start: epoch, End: end, Contains: tc.literal, After: &lower}
			const budget = 1 << 20
			work := store.NewQueryWork(t.Context(), budget)
			var got []checkpoint.BlockRow
			requireRawPageOK(t, g.scan(t.Context(), q, func(item checkpoint.BlockRow) error {
				got = append(got, item)
				return nil
			}, work))
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %d merged rows, want %d in exact key order", len(got), len(tc.want))
			}
			exact := retainedSearchWorkUsed(t, work, budget)
			err := g.scan(t.Context(), q, func(checkpoint.BlockRow) error { return nil },
				store.NewQueryWork(t.Context(), exact-1))
			if !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("scan below measured budget = %v", err)
			}
		})
	}
}

func interleavedRawPageRuns(t testing.TB) (*generation, Query, []checkpoint.BlockRow, uint64) {
	t.Helper()
	tie := epoch.Add(time.Microsecond)
	end := tie.Add(time.Microsecond)
	lines := [...]string{
		strings.Repeat(" café exact payload ", 12),
		strings.Repeat(" café exact message ", 12),
		strings.Repeat(" café exact payload ", 12),
		strings.Repeat(" café exact fallback ", 12),
	}
	var runs [len(lines)][]checkpoint.BlockRow
	const rowsPerRun = 24
	var want []checkpoint.BlockRow
	for i := range len(runs) * rowsPerRun {
		run := i % len(runs)
		item := row(tie, uint64(i), lines[run])
		runs[run] = append(runs[run], item)
		if i != 0 {
			want = append(want, item)
		}
	}
	last := len(runs) - 1
	runs[last] = append(runs[last], row(end, uint64(len(runs)*rowsPerRun), lines[last]))
	dir, _ := segmentFixture(t, runs[:])
	var cat Catalog
	t.Cleanup(func() { requireRawPageOK(t, cat.Close()) })
	_, err := cat.Replace(t.Context(), dir)
	requireRawPageOK(t, err)
	g := cat.current
	g.info.ArchiveCount = uint64(len(runs))
	var decodeWork uint64
	// Two compressed runs, a plain-page run, and an exact-block fallback
	// all alternate at the same timestamp.
	for i, input := range runs[:last] {
		budget := 4 << 10
		if i == 2 {
			budget = 16 << 10
		}
		builder := rawPageBuilder{left: budget}
		defer func() {
			if builder.encoder != nil {
				requireRawPageOK(t, builder.encoder.Close())
			}
		}()
		ranges := []searchRange{{filter: store.NewRetainedByteGramFilter(store.RetainedByteGramsThroughNine)}}
		for _, item := range input {
			ranges[0].filter.AddLine([]byte(item.Row.Line))
			requireRawPageOK(t, builder.add(0, Position{item.Row.TS, item.Ordinal}, []byte(item.Row.Line)))
		}
		requireRawPageOK(t, builder.finish(ranges, budget))
		if len(ranges[0].pages) != 1 {
			t.Fatalf("run %d: got %d pages, want one", i, len(ranges[0].pages))
		}
		p := &ranges[0].pages[0]
		stored := len(p.data) - len(p.records().data)
		if compressed := stored < p.size; compressed != (i < 2) {
			t.Fatalf("run %d: got %d stored bytes for %d original bytes", i, stored, p.size)
		}
		if i < 2 {
			decodeWork += uint64((stored + p.size + 15) / 16)
		}
		g.segments[i].search = ranges
		g.segments[i].block = checkpoint.BlockReader{}
	}
	return g, Query{Start: epoch, End: end, Contains: "café exact", After: &Position{Time: tie}}, want, decodeWork
}

func TestRawSearchMergeInflatesInterleavedPagesOnce(t *testing.T) {
	g, q, want, decodeWork := interleavedRawPageRuns(t)
	measure := func() uint64 {
		t.Helper()
		const budget = 1 << 20
		work := store.NewQueryWork(t.Context(), budget)
		var got []checkpoint.BlockRow
		requireRawPageOK(t, g.scan(t.Context(), q, func(item checkpoint.BlockRow) error {
			got = append(got, item)
			return nil
		}, work))
		if !slices.Equal(got, want) {
			t.Fatalf("got %d rows, want %d exact originals in key order", len(got), len(want))
		}
		return retainedSearchWorkUsed(t, work, budget)
	}
	compressedWork := measure()
	var scratch rawPageScratch
	defer scratch.release()
	for i := range g.segments[:2] {
		p := &g.segments[i].search[0].pages[0]
		records := p.records().data
		plain, err := scratch.decode(p.data[:len(p.data)-len(records)], p.size)
		requireRawPageOK(t, err)
		p.data = append(append(make([]byte, 0, len(plain)+len(records)), plain...), records...)
	}
	if plainWork := measure(); compressedWork != plainWork+decodeWork {
		t.Fatalf("compressed work = %d, want plain work %d plus %d for one decode per page", compressedWork, plainWork, decodeWork)
	}
}

func BenchmarkRawSearchInterleavedPages(b *testing.B) {
	g, q, want, _ := interleavedRawPageRuns(b)
	b.ReportAllocs()
	for b.Loop() {
		seen := 0
		requireRawPageOK(b, g.scan(b.Context(), q, func(item checkpoint.BlockRow) error {
			if seen == len(want) || item != want[seen] {
				b.Fatalf("unexpected row at %d", seen)
			}
			seen++
			return nil
		}, nil))
		if seen != len(want) {
			b.Fatalf("got %d rows, want %d", seen, len(want))
		}
	}
}

func TestRawSearchRangeBoundsExcludeEarlierTies(t *testing.T) {
	tie := epoch.Add(time.Microsecond)
	b := searchRangeBuilder{
		ranges: make([]searchRange, 0, 3), target: 1, packed: true, tier: store.RetainedByteGramsThroughNine,
	}
	keys := []Position{{tie, 4}, {tie, 5}, {tie.Add(time.Microsecond), 0}}
	lines := []string{rawPageTestLiteral, "unrelated row", rawPageTestLiteral}
	for i, key := range keys {
		b.add(key, checkpoint.BlockPosition{}, []byte(lines[i]))
	}
	s := segment{search: b.ranges}
	probes := rawPageProbes{literal: rawPageTestLiteral}
	requireRawPageOK(t, probes.prepareRanges(nil))
	for _, strict := range []bool{false, true} {
		got, err := s.rawRangesMayContain(t.Context(), keys[0], strict, keys[2].Time, probes.ranges, nil)
		requireRawPageOK(t, err)
		if got == strict {
			t.Fatalf("strict=%t selected possible range=%t", strict, got)
		}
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
			defer scratch.release()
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

func TestRawPageDirectoryOffsetLimits(t *testing.T) {
	start := time.Date(9998, time.December, 31, 23, 59, 59, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		first   uint64
		last    uint64
		short   bool
	}{
		{"largest offsets", math.MaxUint32, math.MaxUint64 - math.MaxUint16, math.MaxUint64, true},
		{"distant time", math.MaxUint32 + 1, 0, 1, false},
		{"distant ordinal", time.Nanosecond, 0, math.MaxUint16 + 1, false},
		{"backfill ordinal", time.Nanosecond, 1, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := []Position{{start, tc.first}, {start.Add(tc.elapsed), tc.last}}
			builder := rawPageBuilder{left: 4 << 10}
			for _, key := range keys {
				requireRawPageOK(t, builder.add(0, key, []byte(" café ")))
			}
			requireRawPageOK(t, builder.flush())
			if builder.encoder != nil {
				t.Cleanup(func() { requireRawPageOK(t, builder.encoder.Close()) })
			}
			p := &builder.pages[0]
			if p.short != tc.short {
				t.Fatalf("short directory = %t, want %t", p.short, tc.short)
			}
			dir := p.records()
			for i, want := range keys {
				if got := dir.key(i); got != want {
					t.Fatalf("key %d = %+v, want %+v", i, got, want)
				}
			}
		})
	}
}

func TestRawSearchPageSeekChargesOnlySelectedRows(t *testing.T) {
	seg, rows := rawPageFixture(t)
	pages := seg.search[0].pages
	p := &pages[len(pages)-1]
	want := rows[len(rows)-1]
	// This budget pays for one binary seek and one row from a plain page.
	// It cannot walk the page's other records.
	budget := uint64(1 + bits.Len(uint(p.rows)) + 1 + len(want.Row.Line))
	scratch := new(rawPageScratch)
	defer scratch.release()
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
			pages, _, err := rawPagesInRange(seg.search[0].pages, tc.lower, tc.strict, tc.end, math.MaxInt, nil)
			requireRawPageOK(b, err)
			probes := searchProbes{short: store.PrepareRetainedByteGramProbes(nil, tc.literal)}
			signature := rawPageQueryGrams(tc.literal)
			scratch := new(rawPageScratch)
			defer scratch.release()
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
