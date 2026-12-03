package history

import (
	"crypto/sha256"
	"io"
	"sync"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

// EventRangeReadBytes is the read-ahead bound for one dense posting run.
const EventRangeReadBytes = 32 << 10

type eventLineReader struct {
	source    segmentSource
	block     checkpoint.BlockReader
	cursor    checkpoint.BlockCursor
	scratch   *checkpoint.BlockScratch
	line      [256]byte
	digest    [sha256.Size]byte
	reusable  bool
	rangeRead bool
}

func (r *eventLineReader) release() {
	// The cursor uses its own copy of the immutable, bounded block
	// metadata. It must never keep the segment, directory or meter alive.
	r.source.seg, r.source.dir = nil, nil
	if !r.reusable {
		r.cursor, r.block = checkpoint.BlockCursor{}, checkpoint.BlockReader{}
	}
	if r.scratch != nil {
		r.scratch.Work = nil
	}
}

func (r *eventLineReader) load(s eventSegmentSource, p ingest.Posting, work *store.QueryWork) (store.Row, error) {
	return r.loadLine(s, p, work, false)
}

func (r *eventLineReader) loadRange(s eventSegmentSource, p ingest.Posting, work *store.QueryWork) (store.Row, error) {
	return r.loadLine(s, p, work, true)
}

func (r *eventLineReader) loadLine(s eventSegmentSource, p ingest.Posting, work *store.QueryWork, sequential bool) (store.Row, error) {
	r.rangeRead = sequential
	if r.scratch == nil {
		scratch := checkpoint.NewIndexedBlockScratch(work)
		r.scratch = &scratch
	}
	r.scratch.Work = work
	offset, skip := r.cursor.Position().Coordinates()
	reuse := r.reusable && r.digest == s.seg.digest
	r.reusable = false
	if sequential && reuse && offset < p.Offset && skip > 0 && p.Aux <= 1 &&
		r.source.seg == s.seg && r.source.dir == s.dir {
		// A class scan can skip the last row of a restart. Try one
		// advance to keep the loaded dictionary and column buffers
		// when the next match is immediately across that boundary.
		if err := work.Charge(1); err != nil {
			return store.Row{}, err
		}
		if _, err := r.cursor.Next(r.scratch); err != nil {
			r.source.page = r.source.page[:0]
			return store.Row{}, err
		}
		offset, skip = r.cursor.Position().Coordinates()
	}
	reuse = reuse && offset == p.Offset && skip <= p.Aux
	if reuse {
		if err := work.Charge(uint64(p.Aux - skip)); err != nil {
			return store.Row{}, err
		}
		if r.source.seg != s.seg || r.source.dir != s.dir {
			// Revalidate against the caller's pin before using any
			// restart state retained from a previous scan.
			if err := work.Charge(1); err != nil {
				return store.Row{}, err
			}
			if err := s.seg.checkIdentity(s.dir); err != nil {
				return store.Row{}, err
			}
			r.source.seg, r.source.dir = s.seg, s.dir
		}
		for ; skip < p.Aux; skip++ {
			if _, err := r.cursor.Next(r.scratch); err != nil {
				r.source.page = r.source.page[:0]
				return store.Row{}, err
			}
		}
	} else {
		if r.source.seg != s.seg || r.source.dir != s.dir {
			r.source = segmentSource{seg: s.seg, dir: s.dir, page: r.source.page[:0]}
		}
		r.block, r.digest = s.seg.block, s.seg.digest
		r.cursor = r.block.Cursor(r, r.block.PositionAt(p.Offset, p.Aux))
	}
	row, err := readEventLine(s.seg.name, &r.cursor, p, work, r.scratch, r.line[:])
	r.reusable = err == nil && s.seg.block.Info.DictionaryRows != 0
	if err != nil {
		r.source.page = r.source.page[:0]
	}
	return row, err
}

func (r *eventLineReader) ReadAt(dst []byte, offset int64) (int, error) {
	s := &r.source
	if !r.rangeRead || len(dst) > EventRangeReadBytes {
		return s.ReadAt(dst, offset)
	}
	remaining := s.seg.stat.Size() - offset
	if offset < 0 || int64(len(dst)) > remaining {
		return 0, io.ErrUnexpectedEOF
	}
	start := offset - s.pageOffset
	if start >= 0 && start+int64(len(dst)) <= int64(len(s.page)) {
		return copy(dst, s.page[start:]), nil
	}
	size := int(min(EventRangeReadBytes, remaining))
	if err := r.scratch.Work.Charge((uint64(size) + 15) / 16); err != nil {
		return 0, err
	}
	if cap(s.page) < size {
		s.page = make([]byte, size)
	} else {
		s.page = s.page[:size]
	}
	if err := s.readAt(s.page, offset); err != nil {
		s.page = s.page[:0]
		return 0, err
	}
	s.pageOffset = offset
	return copy(dst, s.page), nil
}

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
	if p.Key&ingest.SourceIPKeyBit == 0 {
		return r.load(s, p, work)
	}
	return r.loadCached(s, p, work)
}

func (r *eventLineReader) loadCached(s eventSegmentSource, p ingest.Posting, work *store.QueryWork) (store.Row, error) {
	if s.seg.block.Info.DictionaryRows == 0 {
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
