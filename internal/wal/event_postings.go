package wal

import (
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"slices"
	"sync"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	// Five address-aware postings fit in the same worst-case spool allowance
	// as four of the previous 40-byte records. The spool is private and built
	// from the selected WAL. Only raw frames and commit records survive restart.
	walEventPostingSize   = 32
	shortEventPostingSize = 24
	eventCoordinateBits   = 22
	eventCoordinateMask   = 1<<eventCoordinateBits - 1
)

// One write covers a prepared frame. Larger frames are written in chunks
// using the same bounded buffer.
var eventPostingBuffers = sync.Pool{
	New: func() any { return new(eventPostingBuffer) },
}

type eventPostingBuffer [walEventPostingSize * maxPreparedPostings]byte

// Typical frames have only a few mapped rows. Keep a smaller backing for
// their encoded postings while a full group is waiting for durable selection.
type smallEventPostingBuffer [32 << 10]byte

var smallEventPostingBuffers = sync.Pool{
	New: func() any { return new(smallEventPostingBuffer) },
}

func takePreparedPostings(size int) []byte {
	if size <= len(smallEventPostingBuffer{}) {
		return smallEventPostingBuffers.Get().(*smallEventPostingBuffer)[:size]
	}
	return eventPostingBuffers.Get().(*eventPostingBuffer)[:size]
}

func putPreparedPostings(data []byte) {
	if cap(data) == len(smallEventPostingBuffer{}) {
		smallEventPostingBuffers.Put((*smallEventPostingBuffer)(data[:cap(data)]))
	} else {
		eventPostingBuffers.Put((*eventPostingBuffer)(data[:cap(data)]))
	}
}

var preparedPostingScratch = sync.Pool{
	New: func() any { return new([maxPreparedPostings + ingest.MaxEventPostings]ingest.Posting) },
}

type postingOrderScratch struct {
	offsets [1 << preparedPostingIndexBits]uint16
	order   [maxPreparedPostings]uint64
}

var postingOrders = sync.Pool{New: func() any { return new(postingOrderScratch) }}

func encodeFrameEventPostings(dst []byte, f *Frame, postings []ingest.Posting) error {
	return encodeEventPostings(dst, f, postings, nil)
}

func encodePreparedEventPostings(dst []byte, f *Frame, postings []ingest.Posting) error {
	if !f.Ordered || len(postings) < 128 {
		ingest.SortPostings(postings)
		return encodeEventPostings(dst, f, postings, nil)
	}
	// For a time-ordered frame, equal keys are already ordered by time
	// and ordinal. Put the high key bits in buckets and sort just the
	// low bits and original index, without moving entire postings.
	const indexBits = preparedPostingIndexBits
	scratch := postingOrders.Get().(*postingOrderScratch)
	defer postingOrders.Put(scratch)
	offsets := &scratch.offsets
	var active [len(scratch.offsets) / 64]uint64
	for _, p := range postings {
		bucket := p.Key >> (64 - indexBits)
		word, bit := bucket/64, uint64(1)<<(bucket%64)
		// Only these buckets will be read. Initialize them on first use
		// so repeated preparations need no clearing pass over the scratch.
		if active[word]&bit == 0 {
			active[word] |= bit
			offsets[bucket] = 0
		}
		offsets[bucket]++
	}
	var next uint16
	for word, mask := range active {
		for mask != 0 {
			i := word*64 + bits.TrailingZeros64(mask)
			offsets[i], next = next, next+offsets[i]
			mask &= mask - 1
		}
	}
	order := scratch.order[:len(postings)]
	for i, p := range postings {
		bucket := p.Key >> (64 - indexBits)
		pos := offsets[bucket]
		order[pos] = p.Key<<indexBits | uint64(i)
		offsets[bucket]++
	}
	var start uint16
	for word, mask := range active {
		for mask != 0 {
			end := offsets[word*64+bits.TrailingZeros64(mask)]
			if end-start > 1 {
				slices.Sort(order[start:end])
			}
			start = end
			mask &= mask - 1
		}
	}
	return encodeEventPostings(dst, f, postings, order)
}

// Short frames can store a posting's timestamp as nanoseconds from the
// frame minimum. The spool is derived and private to this tail, so frames
// covering a wider interval retain the full timestamp encoding.
func (f *Frame) eventPostingSize() int64 {
	if f.shortEventTimes {
		return shortEventPostingSize
	}
	return walEventPostingSize
}

func encodeEventPostings(dst []byte, f *Frame, postings []ingest.Posting, order []uint64) error {
	size := int(f.eventPostingSize())
	minSecond, minNanos := f.MinTime.Unix(), int64(f.MinTime.Nanosecond())
	for i := range postings {
		j := i
		if order != nil {
			j = int(order[i] & (maxPreparedPostings - 1))
		}
		p := postings[j]
		if p.Offset > eventCoordinateMask || p.Aux == 0 || p.Aux-1 > eventCoordinateMask || p.Aux > store.MaxBatch ||
			p.Ordinal >= 1<<(64-2*eventCoordinateBits) || p.Ordinal >= f.NextOrdinal-f.FirstOrdinal {
			return errors.New("WAL event locator cannot fit in spool")
		}
		if p.Key&ingest.SourceIPKeyBit != 0 {
			f.eventIPs.add(p.Key)
		}
		b := dst[i*size:]
		at := uint64(p.Offset) | uint64(p.Aux-1)<<eventCoordinateBits | p.Ordinal<<(2*eventCoordinateBits)
		binary.LittleEndian.PutUint64(b, p.Key)
		binary.LittleEndian.PutUint64(b[8:], at)
		if f.shortEventTimes {
			delta := (p.Seconds-minSecond)*int64(time.Second) + int64(p.Nanos) - minNanos
			if delta < 0 || delta > int64(^uint32(0)) {
				return errors.New("WAL event timestamp outside short frame")
			}
			binary.LittleEndian.PutUint32(b[16:], uint32(delta))
			binary.LittleEndian.PutUint32(b[20:], p.Check)
		} else {
			binary.LittleEndian.PutUint64(b[16:], uint64(p.Seconds))
			binary.LittleEndian.PutUint32(b[24:], p.Nanos)
			binary.LittleEndian.PutUint32(b[28:], p.Check)
		}
	}
	return nil
}

func writeFrameEventPostings(w io.Writer, f *Frame, postings []ingest.Posting) error {
	buf := eventPostingBuffers.Get().(*eventPostingBuffer)
	defer eventPostingBuffers.Put(buf)
	for len(postings) != 0 {
		count := min(len(postings), len(buf)/walEventPostingSize)
		block := buf[:count*walEventPostingSize]
		if err := encodeFrameEventPostings(block, f, postings[:count]); err != nil {
			return err
		}
		n, err := w.Write(block)
		if err != nil {
			return err
		}
		if n != len(block) {
			return io.ErrShortWrite
		}
		postings = postings[count:]
	}
	return nil
}

func readFrameEventPosting(r io.ReaderAt, f *Frame, i int) (ingest.Posting, error) {
	var scratch [walEventPostingSize]byte
	size := f.eventPostingSize()
	buf := scratch[:size]
	n, err := r.ReadAt(buf, f.eventBase+int64(i)*size)
	if err != nil {
		return ingest.Posting{}, err
	}
	if n != len(buf) {
		return ingest.Posting{}, io.ErrUnexpectedEOF
	}
	at := binary.LittleEndian.Uint64(buf[8:])
	ordinal := at >> (2 * eventCoordinateBits)
	if ordinal >= f.NextOrdinal-f.FirstOrdinal {
		return ingest.Posting{}, errors.New("WAL event locator ordinal outside frame")
	}
	posting := ingest.Posting{
		Key: binary.LittleEndian.Uint64(buf[:]), Ordinal: f.FirstOrdinal + ordinal,
		Offset: uint32(at & eventCoordinateMask), Aux: uint32(at>>eventCoordinateBits&eventCoordinateMask) + 1,
	}
	if f.shortEventTimes {
		delta := uint64(binary.LittleEndian.Uint32(buf[16:]))
		nanos := uint64(f.MinTime.Nanosecond()) + delta
		posting.Seconds = f.MinTime.Unix() + int64(nanos/uint64(time.Second))
		posting.Nanos = uint32(nanos % uint64(time.Second))
		posting.Check = binary.LittleEndian.Uint32(buf[20:])
	} else {
		posting.Seconds = int64(binary.LittleEndian.Uint64(buf[16:]))
		posting.Nanos = binary.LittleEndian.Uint32(buf[24:])
		posting.Check = binary.LittleEndian.Uint32(buf[28:])
	}
	return posting, nil
}
