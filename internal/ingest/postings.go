package ingest

import (
	"cmp"
	"encoding/binary"
	"io"
	"slices"
	"time"

	"bog/internal/store"
)

// PostingSize and EventIndexVersion define the on-disk posting layout and
// mapping rules. Increment the version when either changes.
const (
	PostingSize       = 40
	EventIndexVersion = "BOGEVT01"
)

// Posting locates a committed raw row. Offset, Aux and Check are
// storage-specific. The timestamp and global ordinal define merge order.
type Posting struct {
	Key, Ordinal uint64
	Seconds      int64
	Nanos        uint32
	Offset       uint32
	Aux          uint32
	Check        uint32
}

func (p Posting) Time() time.Time { return time.Unix(p.Seconds, int64(p.Nanos)).UTC() }

func ComparePostings(a, b Posting) int {
	return cmp.Or(cmp.Compare(a.Seconds, b.Seconds), cmp.Compare(a.Nanos, b.Nanos), cmp.Compare(a.Ordinal, b.Ordinal))
}

func AppendPostings(dst []Posting, event Event, ts time.Time, ordinal uint64, offset, aux, check uint32) []Posting {
	p := Posting{Ordinal: ordinal, Seconds: ts.Unix(), Nanos: uint32(ts.Nanosecond()), Offset: offset, Aux: aux, Check: check}
	keys := event.indexKeys()
	for i, key := range keys {
		if slices.Contains(keys[:i], key) {
			continue
		}
		p.Key = key
		dst = append(dst, p)
	}
	return dst
}

func CompareIndex(a, b Posting) int {
	return cmp.Or(cmp.Compare(a.Key, b.Key), ComparePostings(a, b))
}

func SortPostings(postings []Posting) { slices.SortFunc(postings, CompareIndex) }

func (p Posting) Encode(b []byte) {
	binary.LittleEndian.PutUint64(b, p.Key)
	binary.LittleEndian.PutUint64(b[8:], p.Ordinal)
	binary.LittleEndian.PutUint64(b[16:], uint64(p.Seconds))
	binary.LittleEndian.PutUint32(b[24:], p.Nanos)
	binary.LittleEndian.PutUint32(b[28:], p.Offset)
	binary.LittleEndian.PutUint32(b[32:], p.Aux)
	binary.LittleEndian.PutUint32(b[36:], p.Check)
}

func DecodePosting(b []byte) Posting {
	return Posting{
		Key: binary.LittleEndian.Uint64(b), Ordinal: binary.LittleEndian.Uint64(b[8:]),
		Seconds: int64(binary.LittleEndian.Uint64(b[16:])), Nanos: binary.LittleEndian.Uint32(b[24:]),
		Offset: binary.LittleEndian.Uint32(b[28:]), Aux: binary.LittleEndian.Uint32(b[32:]),
		Check: binary.LittleEndian.Uint32(b[36:]),
	}
}

// EventRun is one immutable sorted posting range from a pinned WAL frame or
// segment. Load retrieves exactly the row named by a posting in this run.
type EventRun struct {
	Reader io.ReaderAt
	Base   int64
	Count  int
	Load   func(Posting, *store.QueryWork) (store.Row, error)
}

func (r EventRun) Read(i int, work *store.QueryWork) (Posting, error) {
	if err := work.Charge(1); err != nil {
		return Posting{}, err
	}
	var b [PostingSize]byte
	n, err := r.Reader.ReadAt(b[:], r.Base+int64(i)*PostingSize)
	if err == nil && n != len(b) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return Posting{}, err
	}
	return DecodePosting(b[:]), nil
}

// Seek finds the first posting at or after the requested key and lower bound.
func (r EventRun) Seek(key uint64, start time.Time, work *store.QueryWork) (int, error) {
	lower := Posting{Key: key, Seconds: start.Unix(), Nanos: uint32(start.Nanosecond())}
	lo, hi := 0, r.Count
	for lo < hi {
		mid := lo + (hi-lo)/2
		p, err := r.Read(mid, work)
		if err != nil {
			return 0, err
		}
		if CompareIndex(p, lower) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

// WritePostings writes sorted records in bounded chunks.
func WritePostings(w io.Writer, postings []Posting) error {
	var b [PostingSize * 128]byte
	for len(postings) > 0 {
		n := min(len(postings), len(b)/PostingSize)
		for i, p := range postings[:n] {
			p.Encode(b[i*PostingSize:])
		}
		block := b[:n*PostingSize]
		written, err := w.Write(block)
		if err != nil {
			return err
		}
		if written != len(block) {
			return io.ErrShortWrite
		}
		postings = postings[n:]
	}
	return nil
}
