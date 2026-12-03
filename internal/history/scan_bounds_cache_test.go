package history

import (
	"testing"
	"time"
)

func TestScanCacheVersionAcrossAppendOnlyInstalls(t *testing.T) {
	at := func(n int) time.Time { return time.Unix(0, int64(n)).UTC() }
	first, disjoint, backfill, replacement := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	base := &generation{info: Generation{Drained: first}}
	next := &generation{info: Generation{Drained: disjoint}, scanCache: appendScanCacheVersion(base, disjoint, []segment{
		{lo: at(20), hi: at(30)}, {lo: at(12), hi: at(18)},
	})}
	latest := &generation{info: Generation{Drained: backfill}, scanCache: appendScanCacheVersion(next, backfill, []segment{
		{lo: at(5), hi: at(5)},
	})}
	for _, tc := range []struct {
		name       string
		gen        *generation
		start, end int
		want       <-chan struct{}
	}{
		{"exclusive end equals new minimum", latest, 10, 12, first},
		{"inclusive start equals new maximum", latest, 30, 31, disjoint},
		{"start above new maximum", latest, 31, 32, first},
		{"unordered additions", latest, 12, 13, disjoint},
		{"exclusive end equals backfill", latest, 4, 5, first},
		{"backfill tie", latest, 5, 6, backfill},
		{"window spans both additions", latest, 0, 40, backfill},
		{"pinned predecessor", next, 5, 6, first},
		{"fully validated replacement", &generation{info: Generation{Drained: replacement}}, 5, 6, replacement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &Reader{info: tc.gen.info, scanCache: tc.gen.scanCache}
			if got := reader.ScanCacheVersion(at(tc.start), at(tc.end)); got != tc.want {
				t.Fatalf("window [%d,%d) version = %p, want %p", tc.start, tc.end, got, tc.want)
			}
		})
	}
}

func TestScanCacheVersionHasBoundedHistory(t *testing.T) {
	start := time.Unix(0, 0).UTC()
	initial := make(chan struct{})
	current := &generation{info: Generation{Drained: initial}}
	var earliestUpdate <-chan struct{}
	for i := range scanCacheVersionLimit + 1 {
		version := make(chan struct{})
		if i == 0 {
			earliestUpdate = version
		}
		timestamp := start.Add(time.Duration(i+1) * time.Second)
		current = &generation{
			info:      Generation{Drained: version},
			scanCache: appendScanCacheVersion(current, version, []segment{{lo: timestamp, hi: timestamp}}),
		}
	}
	reader := &Reader{info: current.info, scanCache: current.scanCache}
	if len(current.scanCache.updates) != scanCacheVersionLimit {
		t.Fatalf("retained %d updates", len(current.scanCache.updates))
	}
	if got := reader.ScanCacheVersion(start, start.Add(2*time.Second)); got != earliestUpdate {
		t.Fatalf("oldest overlapping version = %p, want %p", got, earliestUpdate)
	}
	if got := reader.ScanCacheVersion(start, start.Add(time.Hour)); got != current.info.Drained {
		t.Fatalf("latest overlapping version = %p, want %p", got, current.info.Drained)
	}
}
