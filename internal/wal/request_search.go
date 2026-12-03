package wal

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"hash/crc32"
	"io"
	"math/bits"
	"runtime/trace"
	"slices"
	"sync/atomic"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// Optional locators share a process-wide allowance across prepared appends,
// recovery, and pinned tails. Nil means a frame needs an exact scan.
const (
	requestFrameLimit      = 4096
	requestEntriesPerFrame = 256
	// A locator takes at most 40 bytes. Keep the existing 384 KiB allowance.
	requestEntryLimit = (384 << 10) / 40
)

var (
	requestFrameCount atomic.Int64
	requestEntryCount atomic.Int64
	emptyRequestFrame = new(requestFrameIndex)
)

type requestFrameIndex struct {
	refs    atomic.Int64
	entries []requestLocator
}

type requestLocator struct {
	key                          uint64
	second                       int64
	ordinal, offset, size, check uint32
	nanos                        uint32
}

func (loc requestLocator) time() time.Time {
	return time.Unix(loc.second, int64(loc.nanos)).UTC()
}

type requestFrameBuilder struct {
	entries      [requestEntriesPerFrame]requestLocator
	records      store.ValidatedBatch
	remaining    []byte
	payload      []byte
	next, size   int
	count, limit int
}

func newRequestFrameBuilder(payload []byte) requestFrameBuilder {
	// Stop at the first key that cannot fit in the available allowance.
	// An empty frame still proves coverage. Publication reserves the
	// actual count since appends and pinned-tail releases can race.
	limit := 0
	if requestFrameCount.Load() < requestFrameLimit {
		limit = int(min(requestEntriesPerFrame, max(0, requestEntryLimit-requestEntryCount.Load())))
	}
	return requestFrameBuilder{remaining: payload, payload: payload, size: len(payload), limit: limit}
}

// Locate the original NDJSON only for rows that supply keys. The validated
// row sequence skips blank lines, so their physical offsets can differ.
func (b *requestFrameBuilder) add(ordinal int, row store.Row) bool {
	var loc requestLocator
	return ingest.RequestKeys(row.Line, func(key uint64) bool {
		if b.count == b.limit {
			return false
		}
		if loc.size == 0 {
			offset, raw := b.record(ordinal)
			if len(raw) == 0 {
				return false
			}
			loc = requestLocator{ordinal: uint32(ordinal), offset: uint32(offset),
				size:   uint32(len(raw)),
				second: row.TS.Unix(), nanos: uint32(row.TS.Nanosecond())}
		}
		loc.key = key
		b.entries[b.count] = loc
		b.count++
		return true
	})
}

func (b *requestFrameBuilder) record(ordinal int) (int, []byte) {
	if b.records.RecordCount() != 0 {
		return b.records.Record(ordinal)
	}
	for len(b.remaining) > 0 {
		offset := b.size - len(b.remaining)
		var raw []byte
		raw, b.remaining, _ = bytes.Cut(b.remaining, []byte{'\n'})
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		b.next++
		if b.next-1 == ordinal {
			return offset, raw
		}
	}
	return 0, nil
}

func (b *requestFrameBuilder) publish() *requestFrameIndex {
	if b.count == 0 {
		return emptyRequestFrame
	}
	defer trace.StartRegion(context.Background(), "wal.request-locators").End()
	if requestFrameCount.Add(1) > requestFrameLimit {
		requestFrameCount.Add(-1)
		return nil
	}
	n := int64(b.count)
	if requestEntryCount.Add(n) > requestEntryLimit {
		requestEntryCount.Add(-n)
		requestFrameCount.Add(-1)
		return nil
	}
	// Calculate checksums only after full coverage and admission are known.
	// Dense frames discard their partial locator set, so checksumming while
	// collecting keys would do this work without ever using the result.
	var previousOrdinal uint32
	var check uint32
	for n := 0; n < b.count; n++ {
		loc := &b.entries[n]
		if n == 0 || loc.ordinal != previousOrdinal {
			check = crc32.Checksum(b.payload[loc.offset:loc.offset+loc.size], table)
			previousOrdinal = loc.ordinal
		}
		loc.check = check
	}
	// Pay for heap backing only when this frame has full coverage and
	// space in the live locator budget. Dense frames take the scan path.
	entries := make([]requestLocator, b.count)
	copy(entries, b.entries[:b.count])
	slices.SortFunc(entries, func(a, b requestLocator) int {
		return cmp.Or(cmp.Compare(a.key, b.key), cmp.Compare(a.ordinal, b.ordinal))
	})
	entries = slices.CompactFunc(entries, func(a, b requestLocator) bool {
		return a.key == b.key && a.ordinal == b.ordinal
	})
	index := &requestFrameIndex{entries: entries}
	index.refs.Store(1)
	return index
}

func (i *requestFrameIndex) release() {
	if i != nil && i != emptyRequestFrame && i.refs.Add(-1) == 0 {
		requestEntryCount.Add(-int64(cap(i.entries)))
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

// candidates starts at the first matching key. The caller stops at the next key.
func (i *requestFrameIndex) candidates(key uint64) []requestLocator {
	first, found := slices.BinarySearchFunc(i.entries, key, func(e requestLocator, key uint64) int {
		return cmp.Compare(e.key, key)
	})
	if !found {
		return nil
	}
	return i.entries[first:]
}

// RequestScanTiming records wall time spent in the WAL request lookup.
type RequestScanTiming struct {
	Uncovered, Read, Decode time.Duration
}

type RequestScanOptions struct {
	// CanWin tests a lower bound in timestamp and local append ordinal
	// order. Its cutoff can only move earlier as rows are visited.
	CanWin func(time.Time, uint64) bool
	// BeforeFirstIndexedRead can establish an earlier cutoff before any
	// row is read. An uncovered frame may read rows first, disabling the hook.
	BeforeFirstIndexedRead func(time.Time) error
	Timing                 *RequestScanTiming
}

// ScanRequests verifies candidate rows from one captured WAL prefix. A frame
// whose coverage could not be proved still takes the original checksum and
// decode path.
func (c *Capture) ScanRequests(ctx context.Context, start, end time.Time, filter ingest.RequestFilter, key uint64,
	work *store.QueryWork, opts RequestScanOptions, visit func(uint64, store.Row) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.withCaptureFile(func(input io.ReaderAt) error {
		frames, err := c.framesInRange(start, end, work)
		if err != nil {
			return err
		}
		match := func(ordinal uint64, row store.Row) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if row.TS.Before(start) || !row.TS.Before(end) {
				return nil
			}
			if opts.CanWin != nil && !opts.CanWin(row.TS, ordinal) {
				return nil
			}
			if err := work.Charge(uint64(len(row.Line))); err != nil {
				return err
			}
			if filter.Matches(row.Line) {
				return visit(ordinal, row)
			}
			return nil
		}
		var header [frameHeader]byte
		var payload []byte
		beforeRead := opts.BeforeFirstIndexedRead
		for _, frame := range frames {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			if frame.MaxTime.Before(start) || !frame.MinTime.Before(end) {
				continue
			}
			lower := frame.MinTime
			if lower.Before(start) {
				lower = start
			}
			if opts.CanWin != nil && !opts.CanWin(lower, frame.FirstOrdinal) {
				continue
			}
			if frame.requests != nil {
				if err := work.Charge(uint64(bits.Len(uint(len(frame.requests.entries))))); err != nil {
					return err
				}
				for _, loc := range frame.requests.candidates(key) {
					if loc.key != key {
						break
					}
					// Locators for a key are in ordinal order. Even when
					// frame timestamps are unordered, lower bounds can
					// only increase as these ordinals advance.
					if opts.CanWin != nil && !opts.CanWin(lower, frame.FirstOrdinal+uint64(loc.ordinal)) {
						break
					}
					if err := work.Charge(1); err != nil {
						return err
					}
					ts := loc.time()
					ordinal := frame.FirstOrdinal + uint64(loc.ordinal)
					if ts.Before(start) || !ts.Before(end) || opts.CanWin != nil && !opts.CanWin(ts, ordinal) {
						continue
					}
					if beforeRead != nil {
						if err := beforeRead(ts); err != nil {
							return err
						}
						beforeRead = nil
						if opts.CanWin != nil && !opts.CanWin(ts, ordinal) {
							continue
						}
					}
					if err := frame.readRequest(input, loc, &payload, work, opts.Timing, match); err != nil {
						return err
					}
				}
				continue
			}
			beforeRead = nil
			if err := frame.scanUncoveredRequests(input, &header, &payload, work, opts.Timing, match); err != nil {
				return err
			}
		}
		return nil
	})
}

func (f Frame) scanUncoveredRequests(input io.ReaderAt, header *[frameHeader]byte, payload *[]byte, work *store.QueryWork,
	timing *RequestScanTiming, visit func(uint64, store.Row) error,
) error {
	if timing != nil {
		started := time.Now()
		defer func() { timing.Uncovered += time.Since(started) }()
	}
	if err := work.Charge(uint64(f.End-f.Start)/16, f.NextOrdinal-f.FirstOrdinal); err != nil {
		return err
	}
	if err := readFrame(io.NewSectionReader(input, f.Start, f.End-f.Start), f.Start, f.End, header, payload); err != nil {
		return err
	}
	next := f.FirstOrdinal
	return store.VisitDecoded(*payload, func(row store.Row) error {
		ordinal := next
		next++
		return visit(ordinal, row)
	})
}

func (f Frame) readRequest(input io.ReaderAt, loc requestLocator, payload *[]byte, work *store.QueryWork, timing *RequestScanTiming,
	visit func(uint64, store.Row) error,
) error {
	available := f.End - f.Start - frameHeader
	if loc.size == 0 || int64(loc.offset)+int64(loc.size) > available || uint64(loc.ordinal) >= f.NextOrdinal-f.FirstOrdinal {
		return errors.New("WAL request locator outside frame")
	}
	if err := work.Charge(uint64(loc.size)); err != nil {
		return err
	}
	n := int(loc.size)
	if cap(*payload) < n {
		*payload = make([]byte, n, min(store.MaxBatch, max(n, 2*cap(*payload))))
	}
	data := (*payload)[:n]
	at := f.Start + frameHeader + int64(loc.offset)
	var started time.Time
	if timing != nil {
		started = time.Now()
	}
	n, err := input.ReadAt(data, at)
	if timing != nil {
		timing.Read += time.Since(started)
	}
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrUnexpectedEOF
	}
	if timing != nil {
		started = time.Now()
	}
	if crc32.Checksum(data, table) != loc.check {
		return errors.New("WAL request row checksum mismatch")
	}
	var row store.Row
	err = store.VisitDecoded(data, func(decoded store.Row) error {
		row = decoded
		return nil
	})
	if timing != nil {
		timing.Decode += time.Since(started)
	}
	if err != nil {
		return err
	}
	if row.TS.Unix() != loc.second || uint32(row.TS.Nanosecond()) != loc.nanos {
		return errors.New("WAL request row timestamp differs from locator")
	}
	return visit(f.FirstOrdinal+uint64(loc.ordinal), row)
}
