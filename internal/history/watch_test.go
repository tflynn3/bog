package history

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

func TestWatchDeltaSelectsBeforeReadingLines(t *testing.T) {
	a, b, c := epoch.Add(time.Second), epoch.Add(2*time.Second), epoch.Add(3*time.Second)
	keep := row(b, 2, "  exact café\r\n ")
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{{
		row(epoch, 4, "before time"), row(a, 0, "before ordinal"),
		row(a, 1, strings.Repeat("too long for a small work budget", 4)),
		keep, row(b, 3, "third candidate"), row(b, 6, "at through"), row(c, 5, "at end"),
	}})
	var cat Catalog
	cleanup(t, cat.Close)
	_, err := cat.Replace(t.Context(), dir)
	requireOK(t, err)
	reader, err := cat.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)

	stop := errors.New("stop scan")
	var scratch WatchScanScratch
	for _, tc := range []struct {
		name        string
		pick        []uint64
		budget      uint64
		selectErrAt uint64
		visitErr    error
		wantProbes  []uint64
		wantRows    []uint64
		wantErr     error
	}{
		{name: "inconclusive rows allowed", pick: []uint64{1, 2, 3}, budget: 1000, wantProbes: []uint64{1, 2, 3}, wantRows: []uint64{1, 2, 3}},
		{name: "only selected lines reconstructed", pick: []uint64{2}, budget: 64, wantProbes: []uint64{1, 2, 3}, wantRows: []uint64{2}},
		{name: "all rejected", budget: 64, wantProbes: []uint64{1, 2, 3}},
		{name: "selector error after read", pick: []uint64{1}, budget: 1000, selectErrAt: 2, wantProbes: []uint64{1, 2}, wantRows: []uint64{1}, wantErr: stop},
		{name: "visitor error after read", pick: []uint64{2}, budget: 64, visitErr: stop, wantProbes: []uint64{1, 2}, wantRows: []uint64{2}, wantErr: stop},
		{name: "budget failure before read", pick: []uint64{1}, budget: 64, wantProbes: []uint64{1}, wantErr: store.ErrQueryWorkExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes, visited []uint64
			reads := 0
			work := store.NewQueryWork(t.Context(), tc.budget)
			options := WatchScanOptions{
				Scratch: &scratch,
				Select: func(_ *checkpoint.BlockCursor, record checkpoint.BlockRecord) (bool, error) {
					probes = append(probes, record.Ordinal)
					if record.Ordinal == tc.selectErrAt {
						return false, stop
					}
					return slices.Contains(tc.pick, record.Ordinal), work.Charge(1)
				},
				LineRead: func() { reads++ },
			}
			err := reader.ScanWatchDeltaWithOptions(t.Context(), Query{Start: a, End: c}, 1, 6, work, options, func(got checkpoint.BlockRow) error {
				visited = append(visited, got.Ordinal)
				if reads != len(visited) || got.Ordinal == keep.Ordinal && got != keep {
					t.Fatalf("read observer = %d, visited ordinals = %v, row = %+v", reads, visited, got)
				}
				return tc.visitErr
			})
			if !errors.Is(err, tc.wantErr) || !slices.Equal(probes, tc.wantProbes) || !slices.Equal(visited, tc.wantRows) || reads != len(tc.wantRows) {
				t.Fatalf("scan: err=%v, probes=%v, visited=%v, reads=%d", err, probes, visited, reads)
			}
		})
	}
}
