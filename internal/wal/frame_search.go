package wal

import (
	"sync"
	"sync/atomic"

	"bog/internal/store"
)

// Cap live bitmap backing at 8 MiB per process across append preparation,
// recovery, replacement staging, the active tail, and retired pinned tails.
// Each bitmap also has one small bookkeeping node. A full budget merely
// leaves subsequent frames on the exact scan path.
const (
	frameSearchNineByteLimit  int64 = 3 << 20
	frameSearchEightByteLimit int64 = 4 << 20
	frameSearchSevenByteLimit int64 = 6 << 20
	frameSearchByteLimit      int64 = 8 << 20
)

var frameSearchBytes atomic.Int64

// frameSearch owns a tail's optional summaries. Only the tail writer
// changes head before publication. The last reader clears the backing.
type frameSearch struct {
	mu   sync.RWMutex
	head *frameSearchSummary
}

type frameSearchSummary struct {
	tail   *frameSearch
	next   *frameSearchSummary
	filter store.RetainedByteGramFilter
}

func (s *frameSearch) prepare() *frameSearchSummary {
	if s == nil {
		return nil
	}
	for {
		used := frameSearchBytes.Load()
		tier := frameSearchTier(used)
		if tier == store.RetainedByteGramsNone {
			return nil
		}
		if frameSearchBytes.CompareAndSwap(used, used+int64(tier.BitmapBytes())) {
			s.head = &frameSearchSummary{tail: s, next: s.head, filter: store.NewRetainedByteGramFilter(tier)}
			return s.head
		}
	}
}

func frameSearchTier(used int64) store.RetainedByteGramTier {
	// An empty pool covers 192 frames through nine bytes, including the
	// 128-frame release workload. Reserve space for lower tiers as it fills.
	if used+int64(store.RetainedByteGramsThroughNine.BitmapBytes()) <= frameSearchNineByteLimit {
		return store.RetainedByteGramsThroughNine
	}
	if used+int64(store.RetainedByteGramsThroughEight.BitmapBytes()) <= frameSearchEightByteLimit {
		return store.RetainedByteGramsThroughEight
	}
	if used+int64(store.RetainedByteGramsThroughSeven.BitmapBytes()) <= frameSearchSevenByteLimit {
		return store.RetainedByteGramsThroughSeven
	}
	if used+int64(store.RetainedByteGramsThroughSix.BitmapBytes()) <= frameSearchByteLimit {
		return store.RetainedByteGramsThroughSix
	}
	return store.RetainedByteGramsNone
}

// addLine runs only during preparation, before anyone can probe the summary.
func (s *frameSearchSummary) addLine(line string) {
	if s != nil {
		s.filter.AddLine([]byte(line))
	}
}

// discardUntil unwinds a failed append or releases a drained tail. Frame
// values can outlive their capture, so clear references to the backing before
// refunding it. A previously copied Frame then falls back to an exact scan.
func (s *frameSearch) discardUntil(keep *frameSearchSummary) {
	s.mu.Lock()
	var released int64
	for s.head != keep {
		summary := s.head
		s.head = summary.next
		released += int64(summary.filter.BitmapBytes())
		summary.next, summary.filter = nil, store.RetainedByteGramFilter{}
	}
	s.mu.Unlock()
	if released != 0 {
		frameSearchBytes.Add(-released)
	}
}

// MayContain tests positions prepared by store.PrepareRetainedByteGramProbes. False
// rules out a match. A positive or unavailable summary requires exact search.
func (f Frame) MayContain(probes store.RetainedByteGramProbes) bool {
	if f.search == nil || probes.Count() == 0 {
		return true
	}
	s := f.search
	s.tail.mu.RLock()
	defer s.tail.mu.RUnlock()
	return s.filter.MayContain(probes)
}
