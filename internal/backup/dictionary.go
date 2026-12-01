package backup

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"io"
	"time"

	"github.com/klauspost/compress/zstd"
)

// The offline verifier implements the v2 wire format independently of the
// writable checkpoint implementation. See checkpoint/BLOCK_FORMAT.md.
const (
	dictionaryVersion = 2
	dictionaryPrefix  = blockHeader + 6
	dictionaryLimit   = 1024
	chunkLimit        = 8 << 10
	chunkRows         = 256
	chunkHeader       = 6
	encodedChunkLimit = chunkLimit - 1
	millisecondStamp  = "2006-01-02T15:04:05.000Z"
)

type dictionaryBlock struct {
	dictionary []byte
	start      int64
}

type dictionaryScratch struct {
	z       io.ReadCloser
	packed  *zstd.Decoder
	input   bytes.Reader
	encoded []byte
	line    []byte
}

type dictionaryCursor struct {
	dictionaryBlock
	offset  int64
	plain   []byte
	left    []byte
	rows    int
	sec, ns int64
	ordinal uint64
}

func (c *dictionaryCursor) load(end int64, read func([]byte, int64) error, s *dictionaryScratch) (err error) {
	if end-c.offset < chunkHeader {
		return corrupt("truncated dictionary restart header")
	}
	var h [chunkHeader]byte
	if err := read(h[:], c.offset); err != nil {
		return err
	}
	compressed, plain, count := int(little.Uint16(h[:2])), int(little.Uint16(h[2:4])), int(little.Uint16(h[4:]))
	start := c.offset + chunkHeader
	if compressed == 0 || compressed >= plain || int64(compressed) > end-start ||
		count == 0 || count > chunkRows || plain < 5*count || plain > chunkLimit {
		return corrupt("invalid dictionary restart bounds")
	}
	if s.encoded == nil {
		s.encoded = make([]byte, encodedChunkLimit)
	}
	if err := read(s.encoded[:compressed], start); err != nil {
		return err
	}
	s.input.Reset(s.encoded[:compressed])
	if s.z == nil {
		s.z = flate.NewReaderDict(&s.input, c.dictionary)
	} else if err := s.z.(flate.Resetter).Reset(&s.input, c.dictionary); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.z.Close()) }()
	if c.plain == nil {
		c.plain = make([]byte, chunkLimit)
	}
	if _, err := io.ReadFull(s.z, c.plain[:plain]); err != nil {
		return err
	}
	var extra [1]byte
	if n, err := s.z.Read(extra[:]); n != 0 || err != io.EOF || s.input.Len() != 0 {
		return corrupt("dictionary restart length mismatch")
	}
	c.offset, c.left, c.rows = start+int64(compressed), c.plain[:plain], count
	c.sec, c.ns, c.ordinal = 0, 0, 0
	return nil
}

type dictionaryLine struct {
	data  []byte
	stamp uint64 // Timestamp insertion offset plus one, or zero.
}

func (l dictionaryLine) size() int {
	if l.stamp == 0 {
		return len(l.data)
	}
	return len(l.data) + len(millisecondStamp)
}

func (l dictionaryLine) appendTo(dst []byte, t time.Time) []byte {
	if l.stamp == 0 {
		return append(dst, l.data...)
	}
	at := l.stamp - 1
	dst = append(dst, l.data[:at]...)
	dst = t.AppendFormat(dst, millisecondStamp)
	return append(dst, l.data[at:]...)
}

func (c *dictionaryCursor) record() (Position, dictionaryLine, error) {
	rest := c.left
	ds, n := binary.Varint(rest)
	if n <= 0 || ds < minTime.Unix()-maxTime.Unix() || ds > maxTime.Unix()-minTime.Unix() {
		return Position{}, dictionaryLine{}, corrupt("invalid dictionary seconds delta")
	}
	rest = rest[n:]
	dn, n := binary.Varint(rest)
	if n <= 0 || dn <= -1e9 || dn >= 1e9 {
		return Position{}, dictionaryLine{}, corrupt("invalid dictionary nanoseconds delta")
	}
	rest = rest[n:]
	xor, n := binary.Uvarint(rest)
	if n <= 0 {
		return Position{}, dictionaryLine{}, corrupt("invalid dictionary ordinal delta")
	}
	rest = rest[n:]
	stamp, n := binary.Uvarint(rest)
	if n <= 0 {
		return Position{}, dictionaryLine{}, corrupt("invalid dictionary timestamp reference")
	}
	rest = rest[n:]
	size, n := binary.Uvarint(rest)
	if n <= 0 || size > uint64(len(rest)-n) || stamp > size+1 {
		return Position{}, dictionaryLine{}, corrupt("invalid dictionary line length or timestamp reference")
	}
	rest = rest[n:]
	c.sec, c.ns, c.ordinal = c.sec+ds, c.ns+dn, c.ordinal^xor
	if c.sec < minTime.Unix() || c.sec > maxTime.Unix() || c.ns < 0 || c.ns >= 1e9 {
		return Position{}, dictionaryLine{}, corrupt("dictionary time outside supported range")
	}
	t := time.Unix(c.sec, c.ns).UTC()
	c.rows--
	c.left = rest[size:]
	if !t.Before(maxTime) || (c.rows == 0) != (len(c.left) == 0) {
		return Position{}, dictionaryLine{}, corrupt("invalid dictionary time or restart row count")
	}
	return Position{t, c.ordinal}, dictionaryLine{rest[:size], stamp}, nil
}
