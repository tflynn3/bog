package wal

import (
	"sync/atomic"

	"bog/internal/store"
)

const (
	recentFrameSlots = 64
	recentFrameBytes = 384 << 10
	recentCacheBytes = 8 << 20
)

// The standalone owner retains up to 8 MiB of recently committed decoded
// rows, enough for one 32-writer wave of typical bulk frames. Captures share
// the slots and never extend their lifetime. The frame metadata verifies
// the key after eviction or a tail replacement.
type recentFrameCache struct {
	slots [recentFrameSlots]atomic.Pointer[recentFrameRows]
	// The writer updates these fields under Log.mu. Readers load the
	// immutable entries directly through the slots.
	next, count int
	bytes       int
}

type recentFrameRows struct {
	fingerprint frameFingerprint
	first       uint64
	rows        []store.Row
	bytes       int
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
	if c == nil || req.records.RecordCount() == 0 || req.liveBytes > recentFrameBytes {
		return
	}
	for c.count == recentFrameSlots || c.bytes+req.liveBytes > recentCacheBytes {
		oldest := (c.next + recentFrameSlots - c.count) % recentFrameSlots
		expired := c.slots[oldest].Swap(nil)
		c.bytes -= expired.bytes
		c.count--
	}
	i := c.next
	// Validated requests own immutable rows. The charge includes the
	// body backing when the rows share it.
	c.slots[i].Store(&recentFrameRows{frame.fingerprint, frame.FirstOrdinal, req.rows, req.liveBytes})
	frame.recentSlot = uint8(i + 1)
	c.bytes += req.liveBytes
	c.count++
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
