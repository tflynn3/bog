package wal

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"

	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	// Five address-aware postings fit in the same worst-case spool allowance
	// as four of the previous 40-byte records. The spool is private and built
	// from the selected WAL. Only raw frames and commit records survive restart.
	walEventPostingSize = 32
	eventCoordinateBits = 22
	eventCoordinateMask = 1<<eventCoordinateBits - 1
)

// One write covers a prepared frame. Larger frames are written in chunks
// using the same bounded buffer.
var eventPostingBuffers = sync.Pool{
	New: func() any { return new(eventPostingBuffer) },
}

type eventPostingBuffer [walEventPostingSize * maxPreparedPostings]byte

func encodeFrameEventPostings(dst []byte, f *Frame, postings []ingest.Posting) error {
	for i, p := range postings {
		if p.Offset > eventCoordinateMask || p.Aux == 0 || p.Aux-1 > eventCoordinateMask || p.Aux > store.MaxBatch ||
			p.Ordinal >= 1<<(64-2*eventCoordinateBits) || p.Ordinal >= f.NextOrdinal-f.FirstOrdinal {
			return errors.New("WAL event locator cannot fit in spool")
		}
		if p.Key&ingest.SourceIPKeyBit != 0 {
			f.eventIPs.add(p.Key)
		}
		b := dst[i*walEventPostingSize:]
		at := uint64(p.Offset) | uint64(p.Aux-1)<<eventCoordinateBits | p.Ordinal<<(2*eventCoordinateBits)
		binary.LittleEndian.PutUint64(b, p.Key)
		binary.LittleEndian.PutUint64(b[8:], at)
		binary.LittleEndian.PutUint64(b[16:], uint64(p.Seconds))
		binary.LittleEndian.PutUint32(b[24:], p.Nanos)
		binary.LittleEndian.PutUint32(b[28:], p.Check)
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
	var buf [walEventPostingSize]byte
	n, err := r.ReadAt(buf[:], f.eventBase+int64(i)*walEventPostingSize)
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
	return ingest.Posting{
		Key: binary.LittleEndian.Uint64(buf[:]), Ordinal: f.FirstOrdinal + ordinal,
		Seconds: int64(binary.LittleEndian.Uint64(buf[16:])), Nanos: binary.LittleEndian.Uint32(buf[24:]),
		Offset: uint32(at & eventCoordinateMask), Aux: uint32(at>>eventCoordinateBits&eventCoordinateMask) + 1,
		Check: binary.LittleEndian.Uint32(buf[28:]),
	}, nil
}
