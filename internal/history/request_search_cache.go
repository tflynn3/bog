package history

import (
	"container/list"
	"sync"

	"bog/internal/store"
)

const (
	requestRowCacheBytes = 384 << 10
	maxCachedRequestLine = 8 << 10
	// Charge for the map, list, and row metadata and for allocation rounding.
	requestRowCacheOverhead = 192
)

// A segment ID names one verified locator index. Append-only successors
// inherit the ID with the index after verifying the immutable file. Scalar
// keys let cached rows outlive pins without retaining segments or locators.
type requestRowKey struct {
	segment      uint64
	offset, skip uint32
}

type cachedRequestRow struct {
	ordinal uint64
	row     store.Row
}

type requestRowCacheEntry struct {
	key requestRowKey
	hit cachedRequestRow
}

func (e requestRowCacheEntry) charge() int {
	return requestRowCacheOverhead + 2*len(e.hit.row.Line)
}

// Only decoded locator rows enter this process-wide cache. Every scan still
// checks segment identity and applies the exact predicate and time bounds.
var retainedRequestRows requestRowCache

type requestRowCache struct {
	mu      sync.Mutex
	entries map[requestRowKey]*list.Element
	recent  list.List
	used    int
}

func (c *requestRowCache) get(key requestRowKey) (cachedRequestRow, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[key]; e != nil {
		c.recent.MoveToFront(e)
		return e.Value.(requestRowCacheEntry).hit, true
	}
	return cachedRequestRow{}, false
}

func (c *requestRowCache) put(key requestRowKey, hit cachedRequestRow) {
	if len(hit.row.Line) > maxCachedRequestLine {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[key]; e != nil {
		c.recent.MoveToFront(e)
		return
	}
	entry := requestRowCacheEntry{key, hit}
	charge := entry.charge()
	for c.used+charge > requestRowCacheBytes {
		e := c.recent.Back()
		stale := c.recent.Remove(e).(requestRowCacheEntry)
		delete(c.entries, stale.key)
		c.used -= stale.charge()
	}
	if c.entries == nil {
		c.entries = make(map[requestRowKey]*list.Element)
	}
	c.entries[key] = c.recent.PushFront(entry)
	c.used += charge
}
