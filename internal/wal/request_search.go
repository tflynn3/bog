package wal

import (
	"math/bits"
	"sync/atomic"

	"bog/internal/ingest"
)

// Optional per-frame filters share a process-wide allowance across staged
// appends, recovery, replacement and pinned tails. A nil filter is uncovered.
const requestFrameLimit = 4096

var requestFrameCount atomic.Int64

type requestFrameIndex struct {
	refs atomic.Int64
	mask requestFrameMask
}

var emptyRequestFrame = new(requestFrameIndex)

type requestFrameMask [16]uint64

func (m *requestFrameMask) add(line string) bool {
	return ingest.RequestKeys(line, func(key uint64) bool {
		for range 3 {
			m[(key>>6)&15] |= uint64(1) << (key & 63)
			key = bits.RotateLeft64(key, 21)
		}
		return true
	})
}

func (m requestFrameMask) publish() *requestFrameIndex {
	if m == (requestFrameMask{}) {
		return emptyRequestFrame
	}
	if requestFrameCount.Add(1) > requestFrameLimit {
		requestFrameCount.Add(-1)
		return nil
	}
	index := &requestFrameIndex{mask: m}
	index.refs.Store(1)
	return index
}

func (i *requestFrameIndex) release() {
	if i != nil && i != emptyRequestFrame && i.refs.Add(-1) == 0 {
		requestFrameCount.Add(-1)
	}
}

func (s *frameSearch) attachRequest(index *requestFrameIndex) {
	if index != nil && index != emptyRequestFrame {
		s.requests = append(s.requests, index)
	}
}

func (s *frameSearch) retainRequest(index *requestFrameIndex) {
	if index != nil && index != emptyRequestFrame {
		index.refs.Add(1)
		s.attachRequest(index)
	}
}

// MayContainRequest rules out a key only when the complete frame was indexed.
// A positive result requires verified frame decoding and an exact raw match.
func (f Frame) MayContainRequest(key uint64) bool {
	if f.requests == nil {
		return true
	}
	for range 3 {
		if f.requests.mask[(key>>6)&15]&(uint64(1)<<(key&63)) == 0 {
			return false
		}
		key = bits.RotateLeft64(key, 21)
	}
	return true
}
