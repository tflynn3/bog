package history

import (
	"errors"
	"fmt"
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
