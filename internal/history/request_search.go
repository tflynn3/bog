package history

import (
	"cmp"
	"context"
	"errors"
	"io"
	"math/bits"
	"os"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	maxLiveRequestEntries    = (2 << 20) / 16
	maxSegmentRequestEntries = maxLiveRequestEntries / 4
	maxCachedRequestLine     = 128
	maxSegmentCachedRequests = 128
	// Each slot owns at most a 128-byte string and 64 bytes of row metadata.
	maxLiveCachedRequests = (384 << 10) / (maxCachedRequestLine + 64)
)

var liveRequestEntries atomic.Int64
var liveCachedRequests atomic.Int64

// Keep one idle indexed decoder warm. Concurrent decoders belong to
// admitted scans and share the same per-request scratch bound.
var requestBlockScratch = make(chan *checkpoint.BlockScratch, 1)

type requestEntry struct {
	key          uint64
	offset, skip uint32
}

type cachedRequest struct {
	offset, skip uint32
	ordinal      uint64
	row          store.Row
}

// Coverage is all or nothing per segment, including when staging runs out of
// allowance. A covered segment without request keys needs no backing.
type segmentRequests struct {
	*requestSegmentIndex
	covered bool
}

// The verified locators and cached rows become immutable before publication.
// All generations that inherit the segment share one charge for their backing.
type requestSegmentIndex struct {
	refs    atomic.Int64
	entries []requestEntry
	cache   []cachedRequest // In block order, with one entry per cached row.
}

func (s *segmentRequests) add(pos checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) {
	if !s.covered || !ingest.MayHaveRequestFields(line) {
		return
	}
	offset, skip := pos.Coordinates()
	hasKey := false
	s.covered = ingest.RequestKeys(string(line), func(key uint64) bool {
		if !s.addEntry(requestEntry{key, offset, skip}) {
			return false
		}
		hasKey = true
		return true
	})
	if !s.covered {
		s.release()
	} else if hasKey && len(line) <= maxCachedRequestLine {
		s.cacheRow(offset, skip, row, line)
	}
}

func (s *segmentRequests) addEntry(entry requestEntry) bool {
	var entries []requestEntry
	if s.requestSegmentIndex != nil {
		entries = s.entries
	}
	if len(entries) == cap(entries) {
		capacity := cap(entries)
		if capacity >= maxSegmentRequestEntries {
			return false
		}
		// Grow large lists in smaller steps so the allowance covers more
		// dense segments and the old and new slices fit during growth.
		growth := capacity
		if capacity >= 1024 {
			growth = capacity / 4
		}
		size := min(maxSegmentRequestEntries, max(16, capacity+growth))
		if liveRequestEntries.Add(int64(size)) > maxLiveRequestEntries {
			liveRequestEntries.Add(-int64(size))
			return false
		}
		next := make([]requestEntry, len(entries), size)
		copy(next, entries)
		liveRequestEntries.Add(-int64(capacity))
		entries = next
		if s.requestSegmentIndex == nil {
			s.requestSegmentIndex = new(requestSegmentIndex)
			s.refs.Store(1)
		}
	}
	s.entries = append(entries, entry)
	return true
}

func (s *requestSegmentIndex) cacheRow(offset, skip uint32, row checkpoint.BlockRecord, line []byte) {
	if len(s.cache) == cap(s.cache) {
		size := max(4, 2*cap(s.cache))
		if size > maxSegmentCachedRequests {
			return
		}
		if liveCachedRequests.Add(int64(size)) > maxLiveCachedRequests {
			liveCachedRequests.Add(-int64(size))
			return
		}
		next := make([]cachedRequest, len(s.cache), size)
		copy(next, s.cache)
		liveCachedRequests.Add(-int64(cap(s.cache)))
		s.cache = next
	}
	s.cache = append(s.cache, cachedRequest{offset, skip, row.Ordinal, store.Row{TS: row.Time, Line: string(line)}})
}

func (s *segmentRequests) finish() {
	if s.requestSegmentIndex == nil {
		return
	}
	slices.SortFunc(s.entries, func(a, b requestEntry) int {
		return cmp.Or(cmp.Compare(a.key, b.key), cmp.Compare(a.offset, b.offset), cmp.Compare(a.skip, b.skip))
	})
	s.entries = slices.Compact(s.entries)
}

func (s *segmentRequests) release() {
	index := s.requestSegmentIndex
	s.requestSegmentIndex = nil
	if index != nil && index.refs.Add(-1) == 0 {
		liveRequestEntries.Add(-int64(cap(index.entries)))
		liveCachedRequests.Add(-int64(cap(index.cache)))
	}
}

func (g *generation) releaseRequestIndexes() {
	for i := range g.segments {
		g.segments[i].requests.release()
	}
}

// RequestScanTiming records wall time spent in the retained request lookup.
type RequestScanTiming struct {
	Uncovered, Decode time.Duration
}

type RequestScanOptions struct {
	// CanWin tests a lower bound in timestamp and local append ordinal
	// order. Its cutoff can only move earlier as rows are visited.
	CanWin func(time.Time, uint64) bool
	Timing *RequestScanTiming
}

func (o RequestScanOptions) canWin(ts time.Time, ordinal uint64) bool {
	return o.CanWin == nil || o.CanWin(ts, ordinal)
}

// ScanRequests visits exact matches on the pinned generation. Segments can
// overlap in time, so the caller orders the combined results by time and ordinal.
func (r *Reader) ScanRequests(ctx context.Context, start, end time.Time, filter ingest.RequestFilter, key uint64,
	work *store.QueryWork, opts RequestScanOptions, visit func(uint64, store.Row) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.withScanGeneration(func(g *generation) error {
		var scratch *checkpoint.BlockScratch
		defer func() {
			if scratch != nil {
				scratch.Work = nil
				select {
				case requestBlockScratch <- scratch:
				default:
				}
			}
		}()
		acquireScratch := func() *checkpoint.BlockScratch {
			if scratch == nil {
				select {
				case scratch = <-requestBlockScratch:
				default:
					decoder := checkpoint.NewIndexedBlockScratch(work)
					scratch = &decoder
				}
				scratch.Work = work
			}
			return scratch
		}
		var line []byte
		for i := range g.segments {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			s := &g.segments[i]
			if s.hi.Before(start) || !s.lo.Before(end) {
				continue
			}
			lower := s.lo
			if lower.Before(start) {
				lower = start
			}
			if !opts.canWin(lower, s.first) {
				continue
			}
			var candidates []requestEntry
			if s.requests.covered {
				if s.requests.requestSegmentIndex == nil {
					continue
				}
				entries := s.requests.entries
				if err := work.Charge(uint64(bits.Len(uint(len(entries))) + 1)); err != nil {
					return err
				}
				first, found := slices.BinarySearchFunc(entries, key, func(e requestEntry, key uint64) int {
					return cmp.Compare(e.key, key)
				})
				if !found {
					continue
				}
				candidates = entries[first:]
			}
			if err := s.scanRequests(ctx, g, start, end, filter, key, candidates, acquireScratch, &line, work, opts, visit); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *segment) scanRequests(ctx context.Context, g *generation, start, end time.Time, filter ingest.RequestFilter, key uint64,
	candidates []requestEntry, acquireScratch func() *checkpoint.BlockScratch, line *[]byte, work *store.QueryWork, opts RequestScanOptions,
	visit func(uint64, store.Row) error,
) (err error) {
	if opts.Timing != nil && !s.requests.covered {
		started := time.Now()
		defer func() { opts.Timing.Uncovered += time.Since(started) }()
	}
	var f *os.File
	defer func() {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	var source *segmentSource
	checkedCache := false
	pos := s.block.Start()
	if !s.requests.covered && s.lo.Before(start) {
		if err := work.Charge(uint64(bits.Len(uint(len(s.points))))); err != nil {
			return err
		}
		i := sort.Search(len(s.points), func(i int) bool {
			return !s.points[i].key.Time.Before(start)
		})
		if i > 0 {
			pos = s.points[i-1].position
		}
	}
	var cursor *checkpoint.BlockCursor
	var scratch *checkpoint.BlockScratch
	visitMatch := func(ordinal uint64, row store.Row) (stop bool, err error) {
		if !filter.Matches(row.Line) {
			return false, nil
		}
		if err := visit(ordinal, row); err != nil {
			return false, err
		}
		// A hit can tighten the cutoff. The rest of this segment is
		// ordered after the hit, including rows at the same timestamp.
		return !opts.canWin(row.TS, ordinal), nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		if len(candidates) != 0 {
			entry := candidates[0]
			if entry.key != key {
				return nil
			}
			candidates = candidates[1:]
			cache := s.requests.cache
			if err := work.Charge(uint64(bits.Len(uint(len(cache))))); err != nil {
				return err
			}
			i, found := slices.BinarySearchFunc(cache, entry, func(row cachedRequest, entry requestEntry) int {
				return cmp.Or(cmp.Compare(row.offset, entry.offset), cmp.Compare(row.skip, entry.skip))
			})
			if found {
				if f == nil && !checkedCache {
					if err := s.checkIdentity(g.dir); err != nil {
						return err
					}
					checkedCache = true
				}
				hit := cache[i]
				if !hit.row.TS.Before(end) || !opts.canWin(hit.row.TS, hit.ordinal) {
					return nil
				}
				if !hit.row.TS.Before(start) {
					if err := work.Charge(uint64(len(hit.row.Line))); err != nil {
						return err
					}
					if stop, err := visitMatch(hit.ordinal, hit.row); stop || err != nil {
						return err
					}
				}
				continue
			}
			pos = s.block.PositionAt(entry.offset, entry.skip)
		} else if s.requests.covered || cursor != nil && cursor.AtEnd() {
			return nil
		}
		// Open and check the actual descriptor before reading uncached
		// rows, even if a cached row already checked the directory entry.
		if f == nil {
			f, err = s.openCaptured(g.dir)
			if err != nil {
				return err
			}
			source = &segmentSource{seg: s, pinned: f}
			decoder := s.block.Cursor(source, pos)
			cursor = &decoder
		} else if s.requests.covered && cursor.Position() != pos {
			// Keep the decoded restart when adjacent candidates share it.
			*cursor = s.block.Cursor(source, pos)
		}
		var started time.Time
		if opts.Timing != nil && s.requests.covered {
			started = time.Now()
		}
		if scratch == nil && s.block.Info.DictionaryRows != 0 {
			scratch = acquireScratch()
		}
		row, err := cursor.Next(scratch)
		if !started.IsZero() {
			opts.Timing.Decode += time.Since(started)
		}
		if err != nil {
			if errors.Is(err, store.ErrQueryWorkExhausted) {
				return err
			}
			if err == io.EOF {
				return corrupt(s.name, "request locator outside block")
			}
			return segmentError(s.name, err)
		}
		if !row.Time.Before(end) || !opts.canWin(row.Time, row.Ordinal) {
			return nil
		}
		if row.Time.Before(start) {
			continue
		}
		if err := work.Charge(uint64(row.LineBytes)); err != nil {
			return err
		}
		if cap(*line) < row.LineBytes {
			*line = make([]byte, 0, min(s.maxLineBytes, max(row.LineBytes, 2*cap(*line))))
		}
		*line = (*line)[:row.LineBytes]
		if !started.IsZero() {
			started = time.Now()
		}
		err = cursor.ReadLine(*line)
		if !started.IsZero() {
			opts.Timing.Decode += time.Since(started)
		}
		if err != nil {
			return segmentError(s.name, err)
		}
		if ingest.MayHaveRequestFields(*line) {
			if stop, err := visitMatch(row.Ordinal, store.Row{TS: row.Time, Line: string(*line)}); stop || err != nil {
				return err
			}
		}
	}
}
