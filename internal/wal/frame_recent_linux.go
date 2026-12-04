package wal

import (
	"sync/atomic"

	"bog/internal/store"
)

const (
	recentFrameSlots = 64
	recentFrameBytes = 128 << 10
)

// The standalone owner retains at most 8 MiB of recently committed, decoded
// rows. Captures share the slots and never extend their lifetime. The frame
// metadata verifies the cache key after eviction or a tail replacement.
type recentFrameCache struct {
	slots [recentFrameSlots]atomic.Pointer[recentFrameRows]
	next  uint8 // updated only under Log.mu
}

type recentFrameRows struct {
	fingerprint frameFingerprint
	first       uint64
	rows        []store.Row
}

// EnableRecentPageRows enables the bounded raw-page cache for a standalone
// owner. Recovered frames have no cached rows.
func (l *Log) EnableRecentPageRows() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.recentRows == nil {
		l.recentRows = &recentFrameCache{}
	}
}

func (c *recentFrameCache) publish(frame *Frame, req *appendRequest) {
	if c == nil || !frame.Ordered || req.records.RecordCount() == 0 || req.liveBytes > recentFrameBytes {
		return
	}
	i := c.next
	// Only validated requests own immutable row slices and line backing.
	// The separately pooled NDJSON body can be returned immediately.
	c.slots[i].Store(&recentFrameRows{frame.fingerprint, frame.FirstOrdinal, req.rows})
	frame.recentSlot = i + 1
	c.next = (i + 1) % recentFrameSlots
}

func (c *recentFrameCache) lookup(frame *Frame) []store.Row {
	if c == nil || frame.recentSlot == 0 {
		return nil
	}
	entry := c.slots[frame.recentSlot-1].Load()
	if entry == nil || entry.first != frame.FirstOrdinal || entry.fingerprint != frame.fingerprint {
		return nil
	}
	return entry.rows
}
