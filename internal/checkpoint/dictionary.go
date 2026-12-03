package checkpoint

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"bog/internal/store"
)

const (
	dictionaryStart    = blockHeaderSize + 6
	maxDictionaryBytes = 1024
	// RestartBufferBytes is the largest live decoded buffer per v2 cursor.
	RestartBufferBytes = 8 << 10
	restartBytes       = RestartBufferBytes
	restartRows        = 256
	restartHeaderSize  = 6
	maxEncodedRestart  = restartBytes - 1
	millisecondLayout  = "2006-01-02T15:04:05.000Z"
)

// dictionaryEncoder measures with one restart of scratch. The caller can
// reserve the exact on-disk size before allocating the destination for the
// second pass. Each encoder is private to one block.
type dictionaryEncoder struct {
	dictionary []byte
	compressed bytes.Buffer
	writer     *flate.Writer
}

func (e *dictionaryEncoder) encode(ctx context.Context, rows []BlockRow, rawSize int, dst []byte) (int, error) {
	var plain [restartBytes]byte
	size := dictionaryStart
	for at := 0; at < len(rows); {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		remaining := rows[at:]
		chunk, count := compactRestart(remaining, plain[:0])
		if count == 0 {
			return 0, nil
		}
		if left := len(remaining) - count; left > 0 && left < count/2 {
			// Share rows with a short final restart so DEFLATE can amortize
			// its framing there as well as in the preceding restart.
			chunk, count = compactRestart(remaining[:(len(remaining)+1)/2], plain[:0])
		}
		if at == 0 {
			if e.writer == nil {
				// The first restart supplies actual log text and compact
				// metadata. Later restarts share this vocabulary.
				e.dictionary = bytes.Clone(chunk[:min(len(chunk), maxDictionaryBytes)])
				var err error
				e.writer, err = flate.NewWriterDict(&e.compressed, flate.DefaultCompression, e.dictionary)
				if err != nil {
					return 0, err
				}
			}
			size += len(e.dictionary)
			if dst != nil {
				if size > len(dst) {
					return 0, errBlock
				}
				binary.LittleEndian.PutUint32(dst[44:48], uint32(rawSize))
				binary.LittleEndian.PutUint16(dst[48:50], uint16(len(e.dictionary)))
				copy(dst[dictionaryStart:size], e.dictionary)
			}
		}
		e.compressed.Reset()
		e.writer.Reset(&e.compressed)
		if _, err := e.writer.Write(chunk); err != nil {
			return 0, errors.Join(err, e.writer.Close())
		}
		if err := e.writer.Close(); err != nil {
			return 0, err
		}
		n := e.compressed.Len()
		end := size + restartHeaderSize + n
		if n == 0 || n >= len(chunk) || end >= rawSize {
			return 0, nil
		}
		if dst != nil {
			if end > len(dst) {
				return 0, errBlock
			}
			h := dst[size : size+restartHeaderSize]
			binary.LittleEndian.PutUint16(h[0:2], uint16(n))
			binary.LittleEndian.PutUint16(h[2:4], uint16(len(chunk)))
			binary.LittleEndian.PutUint16(h[4:6], uint16(count))
			copy(dst[size+restartHeaderSize:end], e.compressed.Bytes())
		}
		size = end
		at += count
	}
	return size, nil
}

// A zero measurement selects raw encoding, including when a single row
// cannot fit a restart.
func (e *dictionaryEncoder) measure(ctx context.Context, rows []BlockRow, rawSize int) (int, error) {
	return e.encode(ctx, rows, rawSize, nil)
}

func (e *dictionaryEncoder) write(ctx context.Context, rows []BlockRow, rawSize int, lo, hi time.Time, dst []byte) error {
	n, err := e.encode(ctx, rows, rawSize, dst)
	if err != nil {
		return err
	}
	if n == 0 || n != len(dst) {
		return errBlock
	}
	sealBlock(dst, dictionaryBlockVersion, len(rows), lo, hi)
	return nil
}

func compactRestart(rows []BlockRow, chunk []byte) ([]byte, int) {
	var sec, nano int64
	var ordinal uint64
	for i, row := range rows[:min(len(rows), restartRows)] {
		if len(row.Row.Line) > restartBytes {
			return chunk, i
		}
		var fields [5 * binary.MaxVarintLen64]byte
		ts := row.Row.TS.UTC()
		newSec, newNano := ts.Unix(), int64(ts.Nanosecond())
		meta := binary.AppendVarint(fields[:0], newSec-sec)
		meta = binary.AppendVarint(meta, newNano-nano)
		meta = binary.AppendUvarint(meta, row.Ordinal^ordinal)
		var stamp [len(millisecondLayout)]byte
		formatted := ts.AppendFormat(stamp[:0], millisecondLayout)
		index := strings.Index(row.Row.Line, string(formatted))
		length := len(row.Row.Line)
		if index >= 0 {
			length -= len(formatted)
		}
		meta = binary.AppendUvarint(meta, uint64(index+1))
		meta = binary.AppendUvarint(meta, uint64(length))
		if len(meta)+length > cap(chunk)-len(chunk) {
			return chunk, i
		}
		chunk = append(chunk, meta...)
		if index < 0 {
			chunk = append(chunk, row.Row.Line...)
		} else {
			chunk = append(chunk, row.Row.Line[:index]...)
			chunk = append(chunk, row.Row.Line[index+len(formatted):]...)
		}
		sec, nano, ordinal = newSec, newNano, row.Ordinal
	}
	return chunk, min(len(rows), restartRows)
}

// BlockScratch is shared by serial cursor advances, even when cursors
// interleave. Only the current decoded restart belongs to each cursor.
type BlockScratch struct {
	Work     *store.QueryWork
	line     []byte
	metadata []byte
	inflater io.ReadCloser
	input    bytes.Reader
	encoded  []byte
	indexed  bool
	zstd     *zstd.Decoder
}

// NewIndexedBlockScratch meters a random-access restart in groups of 16
// compressed and decoded bytes. The locator path also charges skipped
// records and the exact bytes of the selected raw line.
func NewIndexedBlockScratch(work *store.QueryWork) BlockScratch {
	return BlockScratch{Work: work, indexed: true}
}

type decodedRestart struct {
	plain     []byte
	next      int64
	offset    int
	rows      int
	sec, nano int64
	ordinal   uint64
}

type dictionaryRecord struct {
	// line omits the timestamp when stamp is positive (byte offset plus one).
	line  []byte
	stamp int
}

func (r dictionaryRecord) copyLine(dst []byte, t time.Time) {
	if r.stamp == 0 {
		copy(dst, r.line)
		return
	}
	at := r.stamp - 1
	copy(dst, r.line[:at])
	withStamp := t.AppendFormat(dst[:at], millisecondLayout)
	copy(dst[len(withStamp):], r.line[at:])
}

func (c *BlockCursor) nextDictionary(s *BlockScratch) (BlockRecord, error) {
	r := &c.restart
	if r.rows == 0 {
		if err := c.loadRestart(s); err != nil {
			return BlockRecord{}, err
		}
		if s.indexed {
			if err := s.Work.Charge(uint64(c.next.skip)); err != nil {
				return BlockRecord{}, err
			}
		}
		for i := 0; i < c.next.skip; i++ {
			if _, _, err := r.row(); err != nil {
				return BlockRecord{}, err
			}
		}
	}
	record, row, err := r.row()
	if err != nil {
		return BlockRecord{}, err
	}
	c.record, c.dictionaryRow = record, row
	c.next.skip++
	if r.rows == 0 {
		c.next = BlockPosition{offset: r.next}
	}
	return record, nil
}

func (c *BlockCursor) loadRestart(s *BlockScratch) (err error) {
	var h [restartHeaderSize]byte
	if c.reader.size-c.next.offset < restartHeaderSize {
		return errBlock
	}
	if err := readBlockAt(c.source, h[:], c.next.offset); err != nil {
		return err
	}
	n := int(binary.LittleEndian.Uint16(h[:2]))
	plain := int(binary.LittleEndian.Uint16(h[2:4]))
	rows := int(binary.LittleEndian.Uint16(h[4:6]))
	off := c.next.offset + restartHeaderSize
	if n < 1 || n >= plain || int64(n) > c.reader.size-off ||
		rows < 1 || rows > restartRows || plain > restartBytes || plain < rows*5 ||
		c.next.skip < 0 || c.next.skip >= rows {
		return errBlock
	}
	units := n + plain
	if s.indexed {
		units = (units + 15) / 16
	}
	if err := s.Work.Charge(uint64(units)); err != nil {
		return err
	}
	if cap(s.encoded) < maxEncodedRestart {
		s.encoded = make([]byte, maxEncodedRestart)
	}
	if err := readBlockAt(c.source, s.encoded[:n], off); err != nil {
		return err
	}
	s.input.Reset(s.encoded[:n])
	if s.inflater == nil {
		s.inflater = flate.NewReaderDict(&s.input, c.reader.dictionary)
	} else if err := s.inflater.(flate.Resetter).Reset(&s.input, c.reader.dictionary); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.inflater.Close()) }()
	data := c.restart.plain
	if cap(data) < plain {
		data = make([]byte, restartBytes)
	}
	data = data[:plain]
	if _, err := io.ReadFull(s.inflater, data); err != nil {
		return err
	}
	var extra [1]byte
	if n, err := s.inflater.Read(extra[:]); n != 0 || err != io.EOF || s.input.Len() != 0 {
		return errBlock
	}
	c.restart = decodedRestart{plain: data, next: off + int64(n), rows: rows}
	return nil
}

func (r *decodedRestart) row() (BlockRecord, dictionaryRecord, error) {
	data := r.plain[r.offset:]
	ds, n := binary.Varint(data)
	if n <= 0 || ds < minBlockTime.Unix()-maxBlockTime.Unix() || ds > maxBlockTime.Unix()-minBlockTime.Unix() {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	data = data[n:]
	dn, n := binary.Varint(data)
	if n <= 0 || dn <= -1e9 || dn >= 1e9 {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	data = data[n:]
	id, n := binary.Uvarint(data)
	if n <= 0 {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	data = data[n:]
	stamp, n := binary.Uvarint(data)
	if n <= 0 {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	data = data[n:]
	length, n := binary.Uvarint(data)
	if n <= 0 || length > uint64(len(data)-n) || stamp > length+1 {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	data = data[n:]
	r.sec, r.nano, r.ordinal = r.sec+ds, r.nano+dn, r.ordinal^id
	if r.sec < minBlockTime.Unix() || r.sec > maxBlockTime.Unix() || r.nano < 0 || r.nano >= 1e9 {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	t := time.Unix(r.sec, r.nano).UTC()
	r.offset = len(r.plain) - len(data) + int(length)
	r.rows--
	if !validBlockTime(t) || (r.rows == 0) != (r.offset == len(r.plain)) {
		return BlockRecord{}, dictionaryRecord{}, errBlock
	}
	decoded := int(length)
	if stamp != 0 {
		decoded += len(millisecondLayout)
	}
	return BlockRecord{t, r.ordinal, decoded}, dictionaryRecord{data[:length], int(stamp)}, nil
}
