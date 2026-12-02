package history

import (
	"crypto/sha256"
	"sync"

	"bog/internal/ingest"
	"bog/internal/store"
)

// Keep the exact raw lines of up to 1024 short retained hits (512 KiB of
// line data). Entries own only strings and value keys, so they cannot keep
// generations, mappings or query captures alive.
const (
	eventLineCacheEntries = 1024
	eventLineCacheBytes   = 512
)

type eventLineKey struct {
	digest  [sha256.Size]byte
	posting ingest.Posting
}

var retainedEventLines struct {
	mu    sync.Mutex
	lines map[eventLineKey]store.Row
	order [eventLineCacheEntries]eventLineKey
	next  int
}

func (r *eventLineReader) loadExact(s eventSegmentSource, p ingest.Posting, work *store.QueryWork) (store.Row, error) {
	if p.Key&ingest.SourceIPKeyBit == 0 || s.seg.block.Info.DictionaryRows == 0 {
		return r.load(s, p, work)
	}

	key := eventLineKey{s.seg.digest, p}
	cache := &retainedEventLines
	cache.mu.Lock()
	row, ok := cache.lines[key]
	cache.mu.Unlock()
	if ok {
		if err := work.Charge(1, uint64(len(row.Line))); err != nil {
			return store.Row{}, err
		}
		// A capture pins a verified segment identity. Check it even when
		// there are no raw bytes to read for this locator.
		if err := s.seg.checkIdentity(s.dir); err != nil {
			return store.Row{}, err
		}
		return row, nil
	}
	row, err := r.load(s, p, work)
	if err != nil || len(row.Line) > eventLineCacheBytes {
		return row, err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if _, exists := cache.lines[key]; !exists {
		if cache.lines == nil {
			cache.lines = make(map[eventLineKey]store.Row, eventLineCacheEntries)
		}
		if len(cache.lines) == len(cache.order) {
			delete(cache.lines, cache.order[cache.next])
		}
		cache.lines[key] = row
		cache.order[cache.next] = key
		cache.next = (cache.next + 1) % len(cache.order)
	}
	return row, nil
}
