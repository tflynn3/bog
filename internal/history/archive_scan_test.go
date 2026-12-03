package history

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestArchiveScanAboveLegacySegmentLimit(t *testing.T) {
	const segments = checkpoint.MaxSegments + 17
	path := t.TempDir()
	dir, err := os.Open(path)
	requireOK(t, err)
	cleanup(t, dir.Close)

	m := checkpoint.Manifest{Version: 3, Segments: make([]checkpoint.Segment, segments)}
	g := generation{dir: dir, segments: make([]segment, segments), info: Generation{ArchiveCount: segments}}
	defer g.releaseRequestIndexes()
	var rows []checkpoint.BlockRow
	for i := range m.Segments {
		// Each archive holds contiguous ordinals, with timestamps deliberately
		// overlapping every other archive. Equal times need the ordinal tie
		// break even when the scan repeatedly parks and reopens its decoder.
		base := uint64(len(rows))
		raw := fmt.Sprintf("rollprobe archive=%04d", i)
		block := []checkpoint.BlockRow{
			row(epoch, base+1, "earlier "+raw),
			row(epoch.Add(time.Second), base, "later "+raw),
		}
		if i == segments-1 {
			block[0].Row.Line = "type=USER_CMD msg=audit(9.1:1): uid=0 auid=10 msg='cmd=\"stat " + strings.Repeat("b", 2100) + "\" addr=192.0.2.8 res=success'"
		}
		meta := installHistoryRun(t, path, i, block...)
		meta.ArchiveRows = uint32(len(block))
		m.Segments[i] = meta
		sum, ok := parseDigest(meta.SHA256)
		if !ok {
			t.Fatal("invalid fixture digest")
		}
		g.segments[i] = segment{name: meta.Name, digest: sum, archiveFirst: base, archiveRows: meta.ArchiveRows, cold: i >= residentArchiveBlocks}
		rows = append(rows, block...)
	}
	m.NextOrdinal = uint64(len(rows))
	g.info.Boundary.NextOrdinal = m.NextOrdinal
	options := validationOptions{search: true, events: true, archiveIndexes: true}
	requireOK(t, g.validate(t.Context(), m, make([]byte, checkpoint.MaxBlockSize), options))

	slices.SortFunc(rows, func(a, b checkpoint.BlockRow) int {
		x, y := Position{a.Row.TS, a.Ordinal}, Position{b.Row.TS, b.Ordinal}
		switch {
		case x.less(y):
			return -1
		case y.less(x):
			return 1
		default:
			return 0
		}
	})
	var got []checkpoint.BlockRow
	q := Query{Start: epoch, End: epoch.Add(2 * time.Second)}
	work := store.NewQueryWork(t.Context(), 5<<20)
	requireOK(t, g.scan(t.Context(), q, func(r checkpoint.BlockRow) error {
		got = append(got, r)
		return nil
	}, work))
	if !slices.Equal(got, rows) {
		t.Fatalf("got %d rows in bounded scan, want %d in exact chronological order", len(got), len(rows))
	}
	q.After = &Position{rows[segments].Row.TS, rows[segments].Ordinal}
	q.Contains = "rollprobe"
	got = nil
	requireOK(t, g.scan(t.Context(), q, func(r checkpoint.BlockRow) error {
		got = append(got, r)
		return nil
	}, nil))
	if !slices.Equal(got, rows[segments+1:]) {
		t.Fatalf("resumed literal scan returned %d rows, want %d", len(got), len(rows)-segments-1)
	}

	last := &g.segments[segments-1]
	projection := &last.events.projection
	if projection.directory == nil || len(projection.pages) != 0 || len(projection.texts) != 0 {
		t.Fatal("cold archive retained its projection tables")
	}
	page, err := projection.pageAt(0, false, nil)
	requireOK(t, err)
	input := projectionScan{start: epoch, end: epoch.Add(time.Second), next: m.NextOrdinal,
		filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity}}}
	event, hit, err := input.advance(t.Context(), &projectionRun{index: *projection, segment: last})
	requireOK(t, err)
	if !hit || event.event.CommandLine != "stat "+strings.Repeat("b", 2100) || page.count != 1 {
		t.Fatalf("cold projection lookup = %+v, %t", event.key, hit)
	}
	if _, err := os.Stat(filepath.Join(path, projection.directory.name)); err != nil {
		t.Fatal(err)
	}
	if input.codec.decoder != nil {
		input.codec.decoder.Close()
	}
}

func TestArchiveGramSummary(t *testing.T) {
	const literal = "réquête /v3"
	data := make([]byte, rawIndexMaxBytes)
	addArchiveGrams(data, []byte("before "+literal+" after"))
	grams, n := archiveGrams(literal)
	for _, hash := range grams[:n] {
		bit := rawWindowBit(hash, len(data))
		if data[bit/8]&byte(1<<(bit%8)) == 0 {
			t.Fatalf("archive index lost a gram in %q", literal)
		}
	}
}
