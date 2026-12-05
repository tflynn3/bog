package main

import (
	"container/list"
	"context"
	"strings"
	"sync"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
)

// Each owner has a small LRU of exhaustive retained raw scans. These limits include
// empty results and bound memory independently of the request's page size.
const (
	rawLiteralMaxKeyBytes   = 256
	rawLiteralMaxEntries    = 256
	rawLiteralMaxBytes      = 512 << 10
	rawLiteralMaxEntryBytes = 16 << 10
	rawLiteralMaxEntryRows  = 64
	rawLiteralMaxFills      = 2

	// Include both map and list metadata, and spare capacity in the row slice.
	rawLiteralEntryOverhead = 512
	rawLiteralRowOverhead   = 128
)

type rawLiteralKey struct {
	// The version changes whenever a publication can change the retained
	// rows in this window. It holds no reader or file descriptor.
	version    <-chan struct{}
	start, end time.Time
	literal    string
}

type rawLiteralEntry struct {
	key  rawLiteralKey
	rows []checkpoint.BlockRow
	size int
}

type rawLiteralCache struct {
	mu      sync.Mutex
	entries map[rawLiteralKey]*list.Element
	lru     list.List
	bytes   int
	filling map[rawLiteralKey]struct{}
}

// lookup returns a hit, grants a fill, or leaves the caller on the exact scan
// path. Concurrent requests never wait for a scan to populate the cache.
func (c *rawLiteralCache) lookup(key rawLiteralKey) (*rawLiteralEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if node := c.entries[key]; node != nil {
		c.lru.MoveToFront(node)
		return node.Value.(*rawLiteralEntry), false
	}
	if _, busy := c.filling[key]; busy || len(c.filling) >= rawLiteralMaxFills {
		return nil, false
	}
	if c.filling == nil {
		c.filling = make(map[rawLiteralKey]struct{})
	}
	c.filling[key] = struct{}{}
	return nil, true
}

func (c *rawLiteralCache) finish(key rawLiteralKey, entry *rawLiteralEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.filling, key)
	if entry == nil {
		return
	}
	for len(c.entries) >= rawLiteralMaxEntries || c.bytes+entry.size > rawLiteralMaxBytes {
		last := c.lru.Back()
		old := c.lru.Remove(last).(*rawLiteralEntry)
		delete(c.entries, old.key)
		c.bytes -= old.size
	}
	if c.entries == nil {
		c.entries = make(map[rawLiteralKey]*list.Element)
	}
	c.entries[entry.key] = c.lru.PushFront(entry)
	c.bytes += entry.size
}

func (v *retainedView) scanPageHistory(ctx context.Context, q history.Query, visit func(checkpoint.BlockRow) error, work *store.QueryWork, cache *rawLiteralCache) error {
	if cache != nil && v.point.NextOrdinal == 0 {
		// No retained rows can contribute to this capture. Leave the
		// bounded cache available for queries against a checkpoint.
		if err := ctx.Err(); err != nil {
			return err
		}
		return work.Charge()
	}
	// An empty literal caches every retained row in the window under the
	// same fill limits. The caller scans the captured WAL suffix separately.
	if cache == nil || q.After != nil || len(q.Contains) > rawLiteralMaxKeyBytes {
		return v.reader.ScanWithWork(ctx, q, visit, work)
	}
	generation := v.reader.Generation()
	if generation.Drained == nil || [32]byte(generation.ID) != v.point.Generation ||
		generation.Boundary.CoveredOffset != v.point.CoveredOffset || generation.Boundary.NextOrdinal != v.point.NextOrdinal {
		return v.reader.ScanWithWork(ctx, q, visit, work)
	}
	// A new capture must verify any required object ranges. Test the
	// pinned placement before consulting the retained-result cache.
	if v.reader.RemoteOverlap(q.Start, q.End) {
		return v.reader.ScanWithWork(ctx, q, visit, work)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	key := rawLiteralKey{v.reader.ScanCacheVersion(q.Start, q.End), q.Start.UTC(), q.End.UTC(), q.Contains}
	entry, fill := cache.lookup(key)
	if entry != nil {
		if err := work.Charge(1); err != nil {
			return err
		}
		for _, row := range entry.rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			if err := visit(row); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	if !fill {
		return v.reader.ScanWithWork(ctx, q, visit, work)
	}

	size := rawLiteralEntryOverhead + len(key.literal)
	var rows []checkpoint.BlockRow
	var completed *rawLiteralEntry
	defer func() { cache.finish(key, completed) }()
	err := v.reader.ScanWithWork(ctx, q, func(row checkpoint.BlockRow) error {
		if err := visit(row); err != nil {
			return err
		}
		if size <= rawLiteralMaxEntryBytes {
			size += len(row.Row.Line) + rawLiteralRowOverhead
			if size > rawLiteralMaxEntryBytes || len(rows) == rawLiteralMaxEntryRows {
				size = rawLiteralMaxEntryBytes + 1
				rows = nil
			} else {
				// ScanWithWork supplies owned line strings and ordinal positions.
				rows = append(rows, row)
			}
		}
		return nil
	}, work)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && size <= rawLiteralMaxEntryBytes {
		completed = &rawLiteralEntry{key: key, rows: rows, size: size}
		completed.key.literal = strings.Clone(key.literal)
	}
	return err
}
