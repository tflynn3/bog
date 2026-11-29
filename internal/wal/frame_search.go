package wal

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"bog/internal/store"
)

// Cap live bitmap backing at 8 MiB per process across append preparation,
// recovery, replacement staging, the active tail, and retired pinned tails.
// Each bitmap also has one small bookkeeping node. A full budget merely
// leaves subsequent frames on the exact scan path.
const frameSearchByteLimit int64 = 8 << 20
const frameSearchBitmapBytes = int64(unsafe.Sizeof(store.ByteGramFilter{}))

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
	filter *store.ByteGramFilter
}

func (s *frameSearch) prepare() *frameSearchSummary {
	if s == nil {
		return nil
	}
	for {
		used := frameSearchBytes.Load()
		if used > frameSearchByteLimit-frameSearchBitmapBytes {
			return nil
		}
		if frameSearchBytes.CompareAndSwap(used, used+frameSearchBitmapBytes) {
			break
		}
	}
	s.head = &frameSearchSummary{tail: s, next: s.head, filter: new(store.ByteGramFilter)}
	return s.head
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
		summary.next, summary.filter = nil, nil
		released += frameSearchBitmapBytes
	}
	s.mu.Unlock()
	if released != 0 {
		frameSearchBytes.Add(-released)
	}
}

// MayContain tests positions prepared by store.AppendByteGramProbes. False
// rules out a match. A positive or unavailable summary requires exact search.
func (f Frame) MayContain(probes []uint64) bool {
	if f.search == nil || len(probes) == 0 {
		return true
	}
	s := f.search
	s.tail.mu.RLock()
	defer s.tail.mu.RUnlock()
	return s.filter.MayContain(probes)
}
