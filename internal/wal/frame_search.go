package wal

import (
	"sync"
	"sync/atomic"
	"time"

	"bog/internal/store"
)

// Cap live literal indexes at 8 MiB per process across append preparation,
// recovery, replacement staging, the active tail, and retired pinned tails.
// A full budget leaves subsequent frames on the exact scan path.
const (
	frameSearchNineByteLimit  int64 = 3 << 20
	frameSearchEightByteLimit int64 = 4 << 20
	frameSearchSevenByteLimit int64 = 6 << 20
	frameSearchByteLimit      int64 = 8 << 20
)

var frameSearchBytes atomic.Int64

const (
	literalSeekBytesLimit = 2 << 20
	literalSeekMaxPoints  = 32
	literalSeekMinStride  = 32
)

var literalSeekBytes atomic.Int64

type literalSeekPoint struct {
	time   time.Time
	offset uint32
}

// Ordered append frames can carry sparse, validated NDJSON offsets. They
// belong to the same tail lease as the optional literal bitmap.
type literalFrameSeek struct {
	points []literalSeekPoint
	stride int
	bytes  int64
}

// frameSearch owns a tail's optional summaries. The tail writer adds
// references, and the last tail or capture releases them.
type frameSearch struct {
	summaries []*frameSearchSummary
	requests  []*requestFrameIndex
}

type frameSearchSummary struct {
	mu     sync.RWMutex
	refs   int
	filter store.RetainedByteGramFilter
	seek   literalFrameSeek
}

func addLiteralFrameSeek(summary *frameSearchSummary, batch store.ValidatedBatch, rows []store.Row) *frameSearchSummary {
	if batch.RecordCount() == 0 || len(rows) < 2*literalSeekMinStride {
		return summary
	}
	stride := max(literalSeekMinStride, (len(rows)-1)/literalSeekMaxPoints+1)
	count := (len(rows) - 1) / stride
	// Include the point slice, summary bookkeeping and allocator slack.
	// Seek points may use only part of the existing literal index budget.
	charge := int64(128 + 40*count)
	if literalSeekBytes.Add(charge) > literalSeekBytesLimit {
		literalSeekBytes.Add(-charge)
		return summary
	}
	for {
		used := frameSearchBytes.Load()
		if used+charge > frameSearchByteLimit {
			literalSeekBytes.Add(-charge)
			return summary
		}
		if frameSearchBytes.CompareAndSwap(used, used+charge) {
			break
		}
	}
	if summary == nil {
		summary = &frameSearchSummary{refs: 1}
	}
	points := make([]literalSeekPoint, count)
	for i := range points {
		row := (i + 1) * stride
		offset, _ := batch.Record(row)
		points[i] = literalSeekPoint{rows[row].TS, uint32(offset)}
	}
	summary.seek = literalFrameSeek{points, stride, charge}
	return summary
}

func (s *frameSearch) prepare() *frameSearchSummary {
	if s == nil {
		return nil
	}
	summary := reserveFrameSearch()
	s.attach(summary)
	return summary
}

// Reserve private backing without pinning the tail being written or replaced.
func reserveFrameSearch() *frameSearchSummary {
	for {
		used := frameSearchBytes.Load()
		tier := frameSearchTier(used)
		if tier == store.RetainedByteGramsNone {
			return nil
		}
		if frameSearchBytes.CompareAndSwap(used, used+int64(tier.BitmapBytes())) {
			return &frameSearchSummary{refs: 1, filter: store.NewRetainedByteGramFilter(tier)}
		}
	}
}

func (s *frameSearch) attach(summary *frameSearchSummary) {
	if summary != nil {
		s.summaries = append(s.summaries, summary)
	}
}

func (s *frameSearch) retain(summary *frameSearchSummary) {
	if summary != nil {
		summary.mu.Lock()
		summary.refs++
		summary.mu.Unlock()
		s.attach(summary)
	}
}

func (s *frameSearchSummary) release() {
	if s != nil {
		s.mu.Lock()
		s.refs--
		if s.refs == 0 {
			size := s.filter.BitmapBytes()
			s.filter = store.RetainedByteGramFilter{}
			frameSearchBytes.Add(-int64(size) - s.seek.bytes)
			literalSeekBytes.Add(-s.seek.bytes)
			s.seek = literalFrameSeek{}
		}
		s.mu.Unlock()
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

// release unwinds staging or releases a drained tail. Frame values can
// outlive their capture and fall back to an exact scan after the last owner.
func (s *frameSearch) release() {
	for _, summary := range s.summaries {
		summary.release()
	}
	s.summaries = nil
	for _, index := range s.requests {
		index.release()
	}
	s.requests = nil
}

// MayContain tests positions prepared by store.PrepareRetainedByteGramProbes. False
// rules out a match. A positive or unavailable summary requires exact search.
func (f Frame) MayContain(probes store.RetainedByteGramProbes) bool {
	if f.search == nil || probes.Count() == 0 {
		return true
	}
	s := f.search
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.filter.MayContain(probes)
}
