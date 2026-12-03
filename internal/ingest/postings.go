package ingest

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"slices"
	"sort"
	"time"

	"bog/internal/store"
)

// PostingSize and EventIndexVersion define the on-disk posting layout and
// mapping rules. Increment the version when either changes.
const (
	PostingSize       = 40
	EventIndexVersion = "BOGEVT03"
	MaxEventPostings  = 5

	// Reserve a separate key range for class-and-address lookups.
	SourceIPKeyBit   = uint64(1) << 63
	SourceIPSelector = 4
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
	return comparePostingPosition(&a, &b)
}

func comparePostingPosition(a, b *Posting) int {
	if a.Seconds != b.Seconds {
		return cmp.Compare(a.Seconds, b.Seconds)
	}
	if a.Nanos != b.Nanos {
		return cmp.Compare(a.Nanos, b.Nanos)
	}
	return cmp.Compare(a.Ordinal, b.Ordinal)
}

var (
	processClassKey = eventKey(ProcessActivity, 0, [32]byte{})
	accountClassKey = eventKey(AccountChange, 0, [32]byte{})
)

func AppendPostings(dst []Posting, event Event, ts time.Time, ordinal uint64, offset, aux, check uint32) []Posting {
	p := Posting{Ordinal: ordinal, Seconds: ts.Unix(), Nanos: uint32(ts.Nanosecond()), Offset: offset, Aux: aux, Check: check}
	// Audit projections pass only the class here. Reuse the class key
	// instead of hashing it for every row in the batch.
	if event.User == "" && event.Status == 0 {
		switch event.ClassUID {
		case ProcessActivity:
			p.Key = processClassKey
			return append(dst, p)
		case AccountChange:
			p.Key = accountClassKey
			return append(dst, p)
		}
	}
	return appendPostingKeys(dst, p, event.indexKeys(), 0)
}

// PostingKeys gives the retained non-address keys in selector order. A
// verified text table can supply the hash of its referenced field up front.
// Repeated keys are emitted only once when building a posting list.
func (e OCSFEvent) PostingKeys(textHash *[sha256.Size]byte) [4]uint64 {
	switch e.ClassUID {
	case ProcessActivity:
		key := processClassKey
		if e.CommandLine != "" {
			if textHash == nil {
				hash := sha256.Sum256([]byte(e.CommandLine))
				textHash = &hash
			}
			key = eventKey(ProcessActivity, 0, *textHash)
		}
		return [4]uint64{processClassKey, key, key, processClassKey}
	case AccountChange:
		return [4]uint64{accountClassKey, accountClassKey, accountClassKey, accountClassKey}
	}
	if textHash == nil {
		return e.Event.indexKeys()
	}
	number := e.Status
	if e.ClassUID == HTTPActivity {
		number = e.Code
	}
	class, numeric := classAndNumberKeys(e.ClassUID, number)
	return [4]uint64{class, eventKey(e.ClassUID, 0, *textHash), eventKey(e.ClassUID, number, *textHash), numeric}
}

func appendPostingKeys(dst []Posting, p Posting, keys [4]uint64, addressKey uint64) []Posting {
	for i, key := range keys {
		if slices.Contains(keys[:i], key) {
			continue
		}
		p.Key = key
		dst = append(dst, p)
	}
	if addressKey != 0 {
		p.Key = addressKey
		dst = append(dst, p)
	}
	return dst
}

func CompareIndex(a, b Posting) int {
	return comparePostingIndex(&a, &b)
}

func comparePostingIndex(a, b *Posting) int {
	if a.Key != b.Key {
		return cmp.Compare(a.Key, b.Key)
	}
	return comparePostingPosition(a, b)
}

// Compare by index so each comparison can inspect the key and position
// in place. Only swaps move the full posting records.
func SortPostings(postings []Posting) { sort.Sort(postingOrder(postings)) }

type postingOrder []Posting

func (p postingOrder) Len() int           { return len(p) }
func (p postingOrder) Less(i, j int) bool { return comparePostingIndex(&p[i], &p[j]) < 0 }
func (p postingOrder) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }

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
	// Private spool layouts can decode directly into a posting.
	ReadPosting func(int) (Posting, error)
	// Compact retained runs can seek on page fences and check key
	// membership without resolving the referenced projection.
	SeekKey       func(uint64, time.Time, *store.QueryWork) (int, error)
	ReadCandidate func(int, uint64, *store.QueryWork) (Posting, error)
	Project       func(Posting, *store.QueryWork) (OCSFEvent, error)
}

func (r EventRun) Read(i int, work *store.QueryWork) (Posting, error) {
	if err := work.Charge(1); err != nil {
		return Posting{}, err
	}
	if i < 0 || i >= r.Count {
		return Posting{}, io.ErrUnexpectedEOF
	}
	if r.ReadPosting != nil {
		return r.ReadPosting(i)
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

// EventCursor seeks once and advances within one key and half-open time
// range. Runs with a conservative time seek may start before the lower bound.
type EventCursor struct {
	Run        EventRun
	ctx        context.Context
	key        uint64
	start, end time.Time
	work       *store.QueryWork
	next       int
}

func (r EventRun) Candidates(ctx context.Context, key uint64, start, end time.Time, work *store.QueryWork) (EventCursor, error) {
	if err := ctx.Err(); err != nil {
		return EventCursor{}, err
	}
	seek := r.Seek
	if r.SeekKey != nil {
		seek = r.SeekKey
	}
	i, err := seek(key, start, work)
	return EventCursor{Run: r, ctx: ctx, key: key, start: start, end: end, work: work, next: i}, err
}

func (c *EventCursor) Next() (Posting, bool, error) {
	for c.next < c.Run.Count {
		if err := c.ctx.Err(); err != nil {
			return Posting{}, false, err
		}
		i := c.next
		c.next++
		var p Posting
		var err error
		if c.Run.ReadCandidate != nil {
			p, err = c.Run.ReadCandidate(i, c.key, c.work)
		} else {
			p, err = c.Run.Read(i, c.work)
		}
		if err != nil || p.Key != c.key || !p.Time().Before(c.end) {
			c.next = c.Run.Count
			return Posting{}, false, err
		}
		if !p.Time().Before(c.start) {
			return p, true, nil
		}
	}
	return Posting{}, false, nil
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
