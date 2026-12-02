package history

import (
	"os"
	"sync"

	"bog/internal/store"
)

// Cache short projections for repeated exact address lookups. Entries own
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

var retainedEventProjections struct {
	mu    sync.Mutex
	rows  map[eventProjectionKey]eventProjectionValue
	order [eventProjectionCacheEntries]eventProjectionKey
	next  int
}

func (p projectedPostings) cachedProjection(id int, work *store.QueryWork) (projectedRow, bool, error) {
	cache := &retainedEventProjections
	key := eventProjectionKey{p.index.stat, id}
	cache.mu.Lock()
	value, ok := cache.rows[key]
	cache.mu.Unlock()
	if !ok {
		return projectedRow{}, false, nil
	}
	if err := work.Charge(1, value.textWork); err != nil {
		return projectedRow{}, false, err
	}
	f, err := p.index.openCaptured()
	if err != nil {
		return projectedRow{}, false, err
	}
	if err := f.Close(); err != nil {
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
	cache := &retainedEventProjections
	key := eventProjectionKey{p.index.stat, id}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if _, exists := cache.rows[key]; exists {
		return
	}
	if cache.rows == nil {
		cache.rows = make(map[eventProjectionKey]eventProjectionValue, eventProjectionCacheEntries)
	}
	if len(cache.rows) == len(cache.order) {
		delete(cache.rows, cache.order[cache.next])
	}
	cache.rows[key] = eventProjectionValue{row, work}
	cache.order[cache.next] = key
	cache.next = (cache.next + 1) % len(cache.order)
}
