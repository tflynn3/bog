package wal

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"hash/crc32"
	"io"
	"math/bits"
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
	requestEntryLimit      = 16 << 10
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
	ordinal, offset, size, check uint32
}

type requestFrameBuilder struct {
	entries    []requestLocator
	remaining  []byte
	next, size int
}

func newRequestFrameBuilder(payload []byte) requestFrameBuilder {
	return requestFrameBuilder{remaining: payload, size: len(payload)}
}

// Locate the original NDJSON only for rows that supply keys. The validated
// row sequence skips blank lines, so their physical offsets can differ.
func (b *requestFrameBuilder) add(ordinal int, line string) bool {
	var loc requestLocator
	return ingest.RequestKeys(line, func(key uint64) bool {
		if len(b.entries) == requestEntriesPerFrame {
			return false
		}
		if loc.size == 0 {
			for len(b.remaining) > 0 {
				var raw []byte
				offset := b.size - len(b.remaining)
				raw, b.remaining, _ = bytes.Cut(b.remaining, []byte{'\n'})
				if len(bytes.TrimSpace(raw)) == 0 {
					continue
				}
				b.next++
				if b.next-1 == ordinal {
					loc = requestLocator{ordinal: uint32(ordinal), offset: uint32(offset),
						size: uint32(len(raw)), check: crc32.Checksum(raw, table)}
					break
				}
			}
			if loc.size == 0 {
				return false
			}
		}
		loc.key = key
		b.entries = append(b.entries, loc)
		return true
	})
}

func (b *requestFrameBuilder) publish() *requestFrameIndex {
	if len(b.entries) == 0 {
		return emptyRequestFrame
	}
	if requestFrameCount.Add(1) > requestFrameLimit {
		requestFrameCount.Add(-1)
		return nil
	}
	n := int64(cap(b.entries))
	if requestEntryCount.Add(n) > requestEntryLimit {
		requestEntryCount.Add(-n)
		requestFrameCount.Add(-1)
		return nil
	}
	slices.SortFunc(b.entries, func(a, b requestLocator) int {
		return cmp.Or(cmp.Compare(a.key, b.key), cmp.Compare(a.ordinal, b.ordinal))
	})
	entries := slices.CompactFunc(b.entries, func(a, b requestLocator) bool {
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

// ScanRequests verifies candidate rows from one captured WAL prefix. A frame
// whose coverage could not be proved still takes the original checksum and
// decode path.
func (c *Capture) ScanRequests(ctx context.Context, start, end time.Time, filter ingest.RequestFilter, key uint64,
	work *store.QueryWork, visit func(uint64, store.Row) error,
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
			if frame.requests != nil {
				if err := work.Charge(uint64(bits.Len(uint(len(frame.requests.entries))))); err != nil {
					return err
				}
				for _, loc := range frame.requests.candidates(key) {
					if loc.key != key {
						break
					}
					if err := frame.readRequest(input, loc, &payload, work, match); err != nil {
						return err
					}
				}
				continue
			}
			if err := work.Charge(uint64(frame.End-frame.Start)/16, frame.NextOrdinal-frame.FirstOrdinal); err != nil {
				return err
			}
			if err := readFrame(io.NewSectionReader(input, frame.Start, frame.End-frame.Start), frame.Start, frame.End, &header, &payload); err != nil {
				return err
			}
			next := frame.FirstOrdinal
			if err := store.VisitDecoded(payload, func(row store.Row) error {
				ordinal := next
				next++
				return match(ordinal, row)
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (f Frame) readRequest(input io.ReaderAt, loc requestLocator, payload *[]byte, work *store.QueryWork,
	visit func(uint64, store.Row) error,
) error {
	available := f.End - f.Start - frameHeader
	if loc.size == 0 || int64(loc.offset)+int64(loc.size) > available || uint64(loc.ordinal) >= f.NextOrdinal-f.FirstOrdinal {
		return errors.New("WAL request locator outside frame")
	}
	if err := work.Charge(1, uint64(loc.size)); err != nil {
		return err
	}
	n := int(loc.size)
	if cap(*payload) < n {
		*payload = make([]byte, n, min(store.MaxBatch, max(n, 2*cap(*payload))))
	}
	data := (*payload)[:n]
	at := f.Start + frameHeader + int64(loc.offset)
	if n, err := input.ReadAt(data, at); err != nil {
		return err
	} else if n != len(data) {
		return io.ErrUnexpectedEOF
	}
	if crc32.Checksum(data, table) != loc.check {
		return errors.New("WAL request row checksum mismatch")
	}
	return store.VisitDecoded(data, func(row store.Row) error {
		return visit(f.FirstOrdinal+uint64(loc.ordinal), row)
	})
}
