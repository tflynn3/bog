package history

import (
	"os"
	"sync"

	"bog/internal/store"
)

// Cache short projections for repeated exact address and field lookups. Entries own
// their strings and use the verified sidecar's stat snapshot as identity.
// The FIFO bounds both the row count and retained text bytes.
const (
	eventProjectionCacheEntries = 1024
	eventProjectionCacheBytes   = 512
)

type eventProjectionKey struct {
	stat os.FileInfo
	row  int
}

type eventProjectionValue struct {
	row      projectedRow
	textWork uint64
}

// eventCache holds immutable values with no references to capture-owned
// readers. Its callers validate the captured file before using a hit.
type eventCache[K comparable, V any] struct {
	limit int
	mu    sync.Mutex
	items map[K]V
	order []K
	next  int
}

func (c *eventCache[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	value, ok := c.items[key]
	return value, ok
}

func (c *eventCache[K, V]) remember(key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.items[key]; ok {
		return
	}
	if c.items == nil {
		c.items = make(map[K]V, c.limit)
		c.order = make([]K, 0, c.limit)
	}
	if len(c.order) < c.limit {
		c.order = append(c.order, key)
	} else {
		delete(c.items, c.order[c.next])
		c.order[c.next] = key
		c.next = (c.next + 1) % c.limit
	}
	c.items[key] = value
}

var retainedEventProjections = eventCache[eventProjectionKey, eventProjectionValue]{limit: eventProjectionCacheEntries}

func (p projectedPostings) cachedProjection(id int, work *store.QueryWork) (projectedRow, bool, error) {
	key := eventProjectionKey{p.index.stat, id}
	value, ok := retainedEventProjections.get(key)
	if !ok {
		return projectedRow{}, false, nil
	}
	if err := work.Charge(1, value.textWork); err != nil {
		return projectedRow{}, false, err
	}
	if err := p.index.checkCachedIdentity(); err != nil {
		return projectedRow{}, false, err
	}
	return value.row, true, nil
}

func (p projectedPostings) rememberProjection(id int, row projectedRow) {
	e := row.event
	var bytes int
	var work uint64
	for _, text := range [...]string{e.SourceIP, e.User, e.Method, e.Path, e.ActorUID, e.UserUID, e.CommandLine} {
		bytes += len(text)
		work += (uint64(len(text)) + 15) / 16
	}
	if bytes > eventProjectionCacheBytes {
		return
	}
	key := eventProjectionKey{p.index.stat, id}
	retainedEventProjections.remember(key, eventProjectionValue{row, work})
}
