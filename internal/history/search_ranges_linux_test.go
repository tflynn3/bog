package history

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
	"bog/internal/wal"
)

const retainedTestRare = "fault=ECONNRESET/svc"
const retainedTestAbsent = "fault=EPROTO/missing"

func TestSearchRangePrefixReusePreservesEveryGram(t *testing.T) {
	const shared = "Jan 02 00:00:00 edge worker[22]:"
	lines := []string{
		shared + " path=/worker/café first request",
		shared + " path=/worker/café second request",
		shared[:20],
		shared + " path=/worker/café first request",
	}
	b := searchRangeBuilder{
		ranges: make([]searchRange, 0, 2), target: len(lines[0]) + len(lines[1]) + len(lines[2]),
		tier: store.RetainedByteGramsThroughNine,
	}
	var scratch []byte
	for i, line := range lines {
		scratch = append(scratch[:0], line...)
		b.add(Position{Time: epoch, Ordinal: uint64(i)}, checkpoint.BlockPosition{}, scratch)
		clear(scratch)
	}
	if len(b.ranges) != 2 {
		t.Fatalf("built %d ranges, want 2", len(b.ranges))
	}
	for i, group := range [][]string{lines[:3], lines[3:]} {
		want := store.NewRetainedByteGramFilter(b.tier)
		for _, line := range group {
			want.AddLine([]byte(line))
		}
		if !reflect.DeepEqual(b.ranges[i].filter, want) {
			t.Fatalf("range %d differs from indexing full lines", i)
		}
	}
}

func TestSearchRangeChunkReusePreservesEveryGram(t *testing.T) {
	const shared = " path=/worker/café with request state=running and queue ready "
	lines := [][]byte{
		[]byte(strings.Repeat(shared, 5)),
		[]byte(strings.Repeat(shared, 3) + "test boundary between cached and new text"),
		[]byte(strings.Repeat(shared, 3) + "test boundary between cached and new text!"),
		append(make([]byte, 3*searchChunkSize), []byte(shared)...),
	}
	for _, tier := range []store.RetainedByteGramTier{
		store.RetainedByteGramsThroughSix, store.RetainedByteGramsThroughNine,
	} {
		b := searchRangeBuilder{
			ranges: make([]searchRange, 0, 2), target: 1, packed: true, tier: tier,
		}
		want := store.NewRetainedByteGramFilter(tier)
		for i, line := range lines {
			b.add(Position{Time: epoch, Ordinal: uint64(i)}, checkpoint.BlockPosition{}, line)
			want.AddLine(line)
			if i == 0 {
				if !reflect.DeepEqual(b.ranges[0].filter, want) {
					t.Fatalf("tier %d first range differs from full-line indexing", tier)
				}
				want = store.NewRetainedByteGramFilter(tier)
			}
		}
		if len(b.ranges) != 2 || !reflect.DeepEqual(b.ranges[1].filter, want) {
			t.Fatalf("tier %d second range differs from full-line indexing", tier)
		}
	}
}

func retainedSearchRows() []checkpoint.BlockRow {
	rows := make([]checkpoint.BlockRow, 640)
	padding := strings.Repeat(" worker=health path=/live", 39)
	for i := range rows {
		ts := epoch.Add(time.Duration(i/4) * time.Millisecond)
		line := fmt.Sprintf("at %s edge row=%03d", ts.Format("2006-01-02T15:04:05.000Z"), i)
		var marker string
		switch i {
		case 12:
			line += " 6K h0 d+ a9n bdc cak" // Collisions for E7 and OOM.
		case 388, 389, 392, 560:
			line += " café/blue cost=€ code=OOM marker=E7 " + retainedTestRare
			marker = " Y"
		case 390:
			line += " CAFÉ/blue code=oom marker=e7 fault=econnreset/svc"
			marker = " y"
		}
		rows[i] = row(ts, uint64(i), line+padding+marker)
	}
	return rows
}

func dictionarySearchFixture(t *testing.T, rows []checkpoint.BlockRow) (string, manifest) {
	t.Helper()
	return compressedSearchFixture(t, rows, checkpoint.NewDictionaryPublisher)
}

func compressedSearchFixture(t *testing.T, rows []checkpoint.BlockRow, publisher func(*os.Root, *os.File, *checkpoint.Budget) *checkpoint.Publisher) (string, manifest) {
	t.Helper()
	dir := privateDir(t)
	log, err := wal.Open(dir, &store.Store{})
	requireOK(t, err)
	defer func() { requireOK(t, log.Close()) }()
	for first := 0; first < len(rows); first += 64 {
		var payload []byte
		for _, r := range rows[first:min(first+64, len(rows))] {
			payload = fmt.Appendf(payload, "{\"ts\":%q,\"line\":%q}\n", r.Row.TS.Format(time.RFC3339Nano), r.Row.Line)
		}
		appendFrame(t, log, payload)
	}
	root, directory := log.Directory()
	prefix, err := log.Capture(t.Context())
	requireOK(t, err)
	defer func() { requireOK(t, prefix.Release()) }()
	buf, err := root.ReadFile("bog.wal")
	requireOK(t, err)
	budget := checkpoint.NewBudget(checkpoint.Limits{checkpoint.StagingBytes: 8 << 20})
	published, err := publisher(root, directory, budget).
		PublishCaptured(t.Context(), prefix, prefix.CommittedEnd(), nil, prefix.NextOrdinal(), hashText(buf))
	requireOK(t, err)
	return dir, *published
}

func TestRetainedSearchRanges(t *testing.T) {
	for _, dictionary := range []bool{false, true} {
		name := "raw"
		if dictionary {
			name = "dictionary"
		}
		t.Run(name, func(t *testing.T) {
			rows := retainedSearchRows()
			var dir string
			var m manifest
			if dictionary {
				dir, m = dictionarySearchFixture(t, rows)
			} else {
				dir, m = segmentFixture(t, [][]checkpoint.BlockRow{rows})
			}

			ctx := t.Context()
			var cat Catalog
			cleanup(t, cat.Close)
			first, err := cat.Replace(ctx, dir)
			requireOK(t, err)
			if (first.DictionaryRows == uint64(len(rows))) != dictionary || len(cat.current.segments) != 1 {
				t.Fatalf("unexpected fixture layout: %+v, segments %d", first, len(cat.current.segments))
			}
			reader, err := cat.AcquireCurrent()
			requireOK(t, err)
			cleanup(t, reader.Close)
			seg := &cat.current.segments[0]
			if len(seg.search) < 3 {
				t.Fatalf("fixture only has %d ranges", len(seg.search))
			}
			for _, s := range seg.search {
				_, skip := s.position.Coordinates()
				if skip != 0 {
					t.Fatalf("range starts %d records into a restart", skip)
				}
			}

			baseline, _, err := loadAuthority(ctx, cat.current.dir, manifestName)
			requireOK(t, err)
			if len(baseline.segments[0].search) != 0 {
				t.Fatal("validation-only load built search ranges")
			}
			checkRangeSelectivity(t, seg, retainedTestRare, 3)
			checkRangeSelectivity(t, seg, retainedTestAbsent, 0)
			checkRangeSelectivity(t, seg, "OOM", 4)
			checkRangeSelectivity(t, seg, "EIO", 0)
			checkRangeSelectivity(t, seg, "E7", 4)
			checkRangeSelectivity(t, seg, "Z9", 0)
			checkRangeSelectivity(t, seg, "é", 3)
			checkRangeSelectivity(t, seg, "Y", 3)
			checkRangeSelectivity(t, seg, "y", 1)
			checkRangeSelectivity(t, seg, "?", 0)
			for _, literal := range []string{"E7", "OOM"} {
				if !seg.search[0].filter.MayContain(store.PrepareRetainedByteGramProbes(nil, literal)) {
					t.Fatalf("first range must be a false-positive candidate for %q", literal)
				}
			}

			absent := all
			absent.Contains = "?????????"
			probeCount := uint64(store.RetainedByteGramProbeCount(absent.Contains))
			probeBudget := 1 + uint64(bits.Len(uint(len(seg.points)))) + probeCount
			rangeSeekBudget := uint64(bits.Len(uint(len(seg.search))))
			absentBudget := probeBudget + rangeSeekBudget + uint64(len(seg.search))*(2+probeCount)
			for _, tc := range []struct {
				name   string
				budget uint64
				err    error
			}{
				{"prepare probes", probeBudget - 1, store.ErrQueryWorkExhausted},
				{"seek range", probeBudget + rangeSeekBudget - 1, store.ErrQueryWorkExhausted},
				{"test range", probeBudget + rangeSeekBudget, store.ErrQueryWorkExhausted},
				{"test bits", probeBudget + rangeSeekBudget + probeCount, store.ErrQueryWorkExhausted},
				{"charge jump", probeBudget + rangeSeekBudget + 1 + probeCount, store.ErrQueryWorkExhausted},
				{"one unit short", absentBudget - 1, store.ErrQueryWorkExhausted},
				{"all negative ranges", absentBudget, nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					work := store.NewQueryWork(ctx, tc.budget)
					err := reader.ScanWithWork(ctx, absent, func(checkpoint.BlockRow) error {
						t.Fatal("absent literal yielded a row")
						return nil
					}, work)
					if !errors.Is(err, tc.err) {
						t.Fatalf("scan returned %v, want %v", err, tc.err)
					}
					if tc.err == nil && !errors.Is(work.Charge(1), store.ErrQueryWorkExhausted) {
						t.Fatal("exact budget left an unspent unit")
					}
				})
			}
			cancelScan, cancel := context.WithCancel(ctx)
			defer cancel()
			cancelAfterFirst := &cancelRangeCtx{Context: cancelScan, cancel: cancel, checks: 2}
			c := cursor{source: segmentSource{seg: seg, dir: cat.current.dir}}
			selected, err := c.selectRange(cancelAfterFirst, all.End, searchProbes{short: store.PrepareRetainedByteGramProbes(nil, absent.Contains)},
				store.NewQueryWork(ctx, 2+probeCount))
			if selected || !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel between negative ranges: selected=%t, err=%v", selected, err)
			}

			visit := func(checkpoint.BlockRow) error { return errors.New("unexpected match") }
			if err := baseline.scan(ctx, absent, visit, store.NewQueryWork(ctx, absentBudget)); !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("exact scan with %d units returned %v", absentBudget, err)
			}

			for _, literal := range []string{retainedTestRare, "OOM", "€", "E7", "é", "Y"} {
				q := all
				q.Contains = literal
				checkRetainedSearchRows(t, reader, q, []checkpoint.BlockRow{rows[388], rows[389], rows[392], rows[560]})
				clipped := Query{Start: rows[388].Row.TS, End: rows[392].Row.TS, Contains: literal}
				checkRetainedSearchRows(t, reader, clipped, rows[388:390])
				clipped.After = &Position{Time: rows[388].Row.TS, Ordinal: 388}
				checkRetainedSearchRows(t, reader, clipped, rows[389:390])
			}
			checkRetainedSearchRows(t, reader, Query{Start: all.Start, End: all.End, Contains: "oom"}, rows[390:391])
			checkRetainedSearchRows(t, reader, Query{Start: all.Start, End: all.End, Contains: "e7"}, rows[390:391])
			checkRetainedSearchRows(t, reader, Query{Start: all.Start, End: all.End, Contains: "y"}, rows[390:391])
			checkRetainedSearchRows(t, reader, Query{Start: all.Start, End: all.End, Contains: "Z9"}, nil)
			checkRetainedSearchRows(t, reader, Query{Start: all.Start, End: all.End, Contains: retainedTestAbsent}, nil)
			restoredStamp := all
			restoredStamp.Contains = rows[388].Row.TS.Format("2006-01-02T15:04:05.000Z") + " edge"
			checkRetainedSearchRows(t, reader, restoredStamp, rows[388:392])
			// Every fixture line has an in-line timestamp ending in Z.
			for _, literal := range []string{"", "Z"} {
				q := all
				q.Contains = literal
				if err := reader.ScanWithWork(ctx, q, visit, store.NewQueryWork(ctx, absentBudget)); !errors.Is(err, store.ErrQueryWorkExhausted) {
					t.Fatalf("dense scan for %q with %d units returned %v", literal, absentBudget, err)
				}
			}

			// The resumed scan must use the retired generation while the new
			// capture sees its own generation and metadata.
			successor := row(epoch, 0, retainedTestRare+" code=OOM marker=E7 successor")
			nextDir, _ := segmentFixture(t, [][]checkpoint.BlockRow{{successor}})
			_, err = cat.Replace(ctx, nextDir)
			requireOK(t, err)
			select {
			case <-first.Drained:
				t.Fatal("replacement drained a pinned generation")
			default:
			}
			rare := all
			rare.Contains = "E7"
			rare.After = &Position{Time: rows[388].Row.TS, Ordinal: 388}
			checkRetainedSearchRows(t, reader, rare, []checkpoint.BlockRow{rows[389], rows[392], rows[560]})
			fresh, err := cat.AcquireCurrent()
			requireOK(t, err)
			cleanup(t, fresh.Close)
			rare.After = nil
			checkRetainedSearchRows(t, fresh, rare, []checkpoint.BlockRow{successor})

			// Even when every range is negative, a substituted segment is
			// detected using the original capture's file identity.
			path := filepath.Join(dir, m.Segments[0].Name)
			data, err := os.ReadFile(path)
			requireOK(t, err)
			requireOK(t, os.Rename(path, path+".previous"))
			writeFile(t, path, data)
			err = reader.ScanWithWork(ctx, absent, visit, store.NewQueryWork(ctx, absentBudget))
			if !errors.Is(err, ErrIntegrity) {
				t.Fatalf("negative summaries masked a replaced segment: %v", err)
			}
			requireOK(t, reader.Close())
			select {
			case <-first.Drained:
			default:
				t.Fatal("retired generation failed to drain")
			}
		})
	}
}

func TestRetainedFiveByteRangeSelectivity(t *testing.T) {
	for _, dictionary := range []bool{false, true} {
		name := "raw"
		if dictionary {
			name = "dictionary"
		}
		t.Run(name, func(t *testing.T) {
			rows := retainedSearchRows()
			for i := range rows {
				code := [...]string{"E502C", "F502A", "F502B"}[i%3]
				if i == 128 || i == 560 {
					code = "E502A"
				}
				rows[i].Row.Line += " code=" + code
			}
			var dir string
			if dictionary {
				dir, _ = dictionarySearchFixture(t, rows)
			} else {
				dir, _ = segmentFixture(t, [][]checkpoint.BlockRow{rows})
			}
			var catalog Catalog
			cleanup(t, catalog.Close)
			_, err := catalog.Replace(t.Context(), dir)
			requireOK(t, err)
			reader, err := catalog.AcquireCurrent()
			requireOK(t, err)
			cleanup(t, reader.Close)
			seg := &catalog.current.segments[0]
			if len(seg.search) <= 2 {
				t.Fatalf("fixture only has %d ranges", len(seg.search))
			}
			for _, fragment := range []string{"E502", "502A", "502B"} {
				probes := store.PrepareRetainedByteGramProbes(nil, fragment)
				for i := range seg.search {
					if !seg.search[i].filter.MayContain(probes) {
						t.Fatalf("range %d lacks four-byte baseline fragment %q", i, fragment)
					}
				}
				t.Logf("four-byte fragment %q selects all %d ranges", fragment, len(seg.search))
			}
			checkRangeSelectivity(t, seg, "E502A", 2)
			checkRangeSelectivity(t, seg, "E502B", 0)
			hit, miss := all, all
			hit.Contains, miss.Contains = "E502A", "E502B"
			checkRetainedSearchRows(t, reader, hit, []checkpoint.BlockRow{rows[128], rows[560]})
			checkRetainedSearchRows(t, reader, miss, nil)
		})
	}
}

func TestRetainedCommonSixByteRangeWork(t *testing.T) {
	const hit, miss = "E7142AX-retry", "E7142BX-retry"
	rows := retainedSearchRows()
	for i := range rows {
		var line strings.Builder
		fmt.Fprintf(&line, "app WARN req=%d ms=%d E7142A-cancel F7142AX-retry E7142B-cancel F7142BX-retry", i, i%503)
		if i == 128 || i == 560 {
			line.WriteString(" incident=" + hit)
		}
		if i == 16 {
			line.WriteString(" needle78!")
		}
		if i == 17 {
			line.WriteString(" eedle78!?")
		}
		for j := 0; line.Len() < 980; j++ {
			fmt.Fprintf(&line, " hop=%d peer=10.0.0.%d route=/svc/%d", j, 1+(i+j)%61, (i+j)%31)
		}
		rows[i].Row.Line = line.String()[:980]
	}
	dir, _ := dictionarySearchFixture(t, rows)
	var catalog Catalog
	cleanup(t, catalog.Close)
	started := time.Now()
	_, err := catalog.Replace(t.Context(), dir)
	requireOK(t, err)
	t.Logf("checkpoint validation and indexing for %d rows: %s", len(rows), time.Since(started))
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)
	seg := &catalog.current.segments[0]
	for _, tc := range []struct {
		literal       string
		want          []checkpoint.BlockRow
		maxCandidates int
	}{
		{"E7142AX", []checkpoint.BlockRow{rows[128], rows[560]}, 3},
		{"E7142BX", nil, 1},
		{hit, []checkpoint.BlockRow{rows[128], rows[560]}, 3},
		{miss, nil, 1},
	} {
		q := all
		q.Contains = tc.literal
		// The same ranges under six-byte probing would all require scans.
		for j := 0; j+6 <= len(tc.literal); j++ {
			fragment := tc.literal[j : j+6]
			probes := store.PrepareRetainedByteGramProbes(nil, fragment)
			for i := range seg.search {
				if !seg.search[i].filter.MayContain(probes) {
					t.Fatalf("range %d lacks six-byte fragment %q", i, fragment)
				}
			}
		}
		t.Logf("six-byte fragments of %q select all %d ranges", tc.literal, len(seg.search))
		checkRangeSelectivity(t, seg, tc.literal, tc.maxCandidates)
		const budget = 512 << 10
		work := store.NewQueryWork(t.Context(), budget)
		var got []checkpoint.BlockRow
		requireOK(t, reader.ScanWithWork(t.Context(), q, func(r checkpoint.BlockRow) error {
			got = append(got, r)
			return nil
		}, work))
		if !slices.Equal(got, tc.want) {
			t.Fatalf("scan %q returned %d rows, want %d exact rows", q.Contains, len(got), len(tc.want))
		}
		t.Logf("%q scan work: %d units", q.Contains, retainedSearchWorkUsed(t, work, budget))
	}
	q := all
	q.Contains = "needle78!?"
	if !seg.search[0].filter.MayContain(store.PrepareRetainedByteGramProbes(nil, q.Contains)) {
		t.Fatal("separate nine-byte windows must admit an exact scan")
	}
	visit := func(checkpoint.BlockRow) error { return errors.New("unexpected match") }
	if err := reader.ScanWithWork(t.Context(), q, visit, store.NewQueryWork(t.Context(), 512)); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("positive summary with insufficient scan budget: %v", err)
	}
	checkRetainedSearchRows(t, reader, q, nil)
}

func TestRetainedRangeBitmapBudget(t *testing.T) {
	short := store.RetainedByteGramsThroughSix.BitmapBytes()
	seven := store.RetainedByteGramsThroughSeven.BitmapBytes()
	eight := store.RetainedByteGramsThroughEight.BitmapBytes()
	nine := store.RetainedByteGramsThroughNine.BitmapBytes()
	line := make([]byte, searchRangeBytes)
	for _, tc := range []struct {
		name              string
		budget, summaries int
		backing           int
	}{
		{"unavailable", short - 1, 0, 0},
		{"short only", seven - 1, (seven - 1) / short, short},
		{"seven-byte", 2 * seven, 2, seven},
		{"eight-byte", 2 * eight, 2, eight},
		{"nine-byte", 2 * nine, 2, nine},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newSearchRangeBuilder(checkpoint.BlockInfo{DecodedSize: 4 * len(line), Rows: 4}, tc.budget)
			for i := range 4 {
				b.add(Position{Ordinal: uint64(i)}, checkpoint.BlockPosition{}, line)
			}
			if len(b.ranges) != tc.summaries {
				t.Fatalf("retained %d summaries, want %d", len(b.ranges), tc.summaries)
			}
			var used, longUsed int
			for _, r := range b.ranges {
				got := r.filter.BitmapBytes()
				if got != tc.backing {
					t.Fatalf("retained %d bitmap bytes for a range, want %d", got, tc.backing)
				}
				used += got
				if r.long != nil {
					longUsed += store.LongByteGramFilterBytes
				}
			}
			if used > tc.budget {
				t.Fatalf("retained %d bitmap bytes, budget is %d", used, tc.budget)
			}
			if longUsed > 2*tc.budget {
				t.Fatalf("retained %d long bitmap bytes, budget is %d", longUsed, 2*tc.budget)
			}
		})
	}
}

func TestRetainedCommonSevenByteRangeWork(t *testing.T) {
	testRetainedCommonFragmentRangeWork(t, 7, "E7142AX9-retry", "E7142BX9-retry")
}

func TestRetainedCommonEightByteRangeWork(t *testing.T) {
	testRetainedCommonFragmentRangeWork(t, 8, "E7142AX9Q-retry", "E7142BX9Q-retry")
}

func testRetainedCommonFragmentRangeWork(t *testing.T, width int, hit, miss string) {
	t.Helper()
	const total = 16384
	const budget = 4_194_304
	var windows []string
	for _, literal := range []string{hit, miss} {
		for i := 0; i+width <= len(literal); i++ {
			windows = append(windows, literal[i:i+width])
		}
	}
	decoys := strings.Join(windows, " ")
	rows := make([]checkpoint.BlockRow, total)
	for i := range rows {
		line := make([]byte, 0, 1024)
		switch i % 3 {
		case 0:
			line = fmt.Appendf(line, "app WARN req=%d ms=%d", i, i%503)
		case 1:
			line = fmt.Appendf(line, "access 192.0.2.%d GET /orders/%d 502", 1+i%254, i)
		case 2:
			line = fmt.Appendf(line, "kernel WARN dev=vd%d sector=%d", i%8, i)
		}
		line = append(line, ' ')
		line = append(line, decoys...)
		if i == 0 || i == 12000 || i == 12001 {
			line = append(line, (" " + hit)...)
		}
		for j := 0; len(line) < 980; j++ {
			line = fmt.Appendf(line, " hop=%d peer=10.0.0.%d route=/svc/%d", j, 1+(i+j)%61, (i+j)%31)
		}
		ms := i
		if i == 12001 {
			ms = 12000
		}
		rows[i] = row(epoch.Add(time.Duration(ms)*time.Millisecond), uint64(i), string(line[:980]))
	}
	dir, _ := dictionarySearchFixture(t, rows)
	ctx := t.Context()
	var catalog Catalog
	cleanup(t, catalog.Close)
	info, err := catalog.Replace(ctx, dir)
	requireOK(t, err)
	if info.DictionaryRows != total {
		t.Fatalf("checkpoint has %d dictionary rows, want %d", info.DictionaryRows, total)
	}
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)
	g := catalog.current
	baseline, _, err := loadAuthority(ctx, g.dir, manifestName)
	requireOK(t, err)

	var ranges, backing int
	for _, seg := range g.segments {
		for _, r := range seg.search {
			_, skip := r.position.Coordinates()
			if skip != 0 {
				t.Fatalf("range starts %d rows into a dictionary restart", skip)
			}
			ranges++
			backing += r.filter.BitmapBytes()
		}
	}
	if ranges == 0 || backing != ranges*store.RetainedByteGramsThroughNine.BitmapBytes() || backing > generationSearchBitmapLimit {
		t.Fatalf("generation has %d ranges with %d bytes of bitmap backing", ranges, backing)
	}
	t.Logf("%d ranges use %d bitmap bytes", ranges, backing)

	want := []checkpoint.BlockRow{rows[0], rows[12000], rows[12001]}
	for _, tc := range []struct {
		literal       string
		rows          []checkpoint.BlockRow
		maxCandidates int
		maxWork       uint64
	}{
		{hit, want, 4, 1 << 20}, {miss, nil, 0, 32 << 10},
		{hit[:width+1], want, 4, 1 << 20}, {miss[:width+1], nil, 0, 32 << 10},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			probes := store.PrepareRetainedByteGramProbes(nil, tc.literal)
			var fragmentProbes []store.RetainedByteGramProbes
			for i := 0; i+width <= len(tc.literal); i++ {
				fragmentProbes = append(fragmentProbes, store.PrepareRetainedByteGramProbes(nil, tc.literal[i:i+width]))
			}
			var candidates int
			for _, seg := range g.segments {
				if len(seg.search) == 0 {
					t.Fatal("fixture contains an unindexed segment")
				}
				for _, r := range seg.search {
					for _, fragment := range fragmentProbes {
						if !r.filter.MayContain(fragment) {
							t.Fatalf("range rejected a common %d-byte fragment", width)
						}
					}
					if r.filter.MayContain(probes) {
						candidates++
					}
				}
			}
			if candidates > tc.maxCandidates {
				t.Fatalf("selected %d of %d ranges, want at most %d", candidates, ranges, tc.maxCandidates)
			}

			q := Query{Start: epoch, End: epoch.Add(total * time.Millisecond), Contains: tc.literal}
			if err := baseline.scan(ctx, q, func(checkpoint.BlockRow) error { return nil }, store.NewQueryWork(ctx, budget)); !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("scan without summaries = %v, want work exhaustion", err)
			}
			work := store.NewQueryWork(ctx, budget)
			var got []checkpoint.BlockRow
			requireOK(t, reader.ScanWithWork(ctx, q, func(r checkpoint.BlockRow) error {
				got = append(got, r)
				return nil
			}, work))
			if !slices.Equal(got, tc.rows) {
				t.Fatalf("returned %d rows, want %d exact rows", len(got), len(tc.rows))
			}
			used := retainedSearchWorkUsed(t, work, budget)
			if used > tc.maxWork {
				t.Fatalf("charged %d units, want at most %d", used, tc.maxWork)
			}
			t.Logf("selected %d/%d ranges and charged %d units; each %d-byte fragment selects all ranges",
				candidates, ranges, used, width)
		})
	}
}

func retainedSearchWorkUsed(t *testing.T, work *store.QueryWork, budget uint64) uint64 {
	t.Helper()
	used := budget
	for n := budget; n > 0; n >>= 1 {
		if err := work.Charge(n); err == nil {
			used -= n
		} else if !errors.Is(err, store.ErrQueryWorkExhausted) {
			t.Fatal(err)
		}
	}
	return used
}

func checkRangeSelectivity(t *testing.T, s *segment, literal string, maxPossible int) {
	t.Helper()
	probes := store.PrepareRetainedByteGramProbes(nil, literal)
	possible := 0
	for i := range s.search {
		if s.search[i].filter.MayContain(probes) {
			possible++
		}
	}
	t.Logf("%q selects %d/%d ranges", literal, possible, len(s.search))
	if possible > maxPossible {
		t.Fatalf("possible ranges = %d, want at most %d", possible, maxPossible)
	}
}

func checkRetainedSearchRows(t *testing.T, reader *Reader, q Query, want []checkpoint.BlockRow) {
	t.Helper()
	var got []checkpoint.BlockRow
	err := reader.ScanWithWork(t.Context(), q, func(r checkpoint.BlockRow) error {
		got = append(got, r)
		return nil
	}, store.NewQueryWork(t.Context(), 512<<10))
	requireOK(t, err)
	if !slices.Equal(got, want) {
		ordinals := func(rows []checkpoint.BlockRow) []uint64 {
			var out []uint64
			for _, r := range rows {
				out = append(out, r.Ordinal)
			}
			return out
		}
		t.Fatalf("scan %q returned ordinals %v, want %v (including exact lines)", q.Contains, ordinals(got), ordinals(want))
	}
}

type cancelRangeCtx struct {
	context.Context
	cancel context.CancelFunc
	checks int
}

func (c *cancelRangeCtx) Err() error {
	c.checks--
	if c.checks == 0 {
		c.cancel()
	}
	return c.Context.Err()
}
