package checkpoint

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"time"
	"unicode/utf8"

	"bog/internal/store"
)

const (
	minEncodedBlockSize    = blockHeaderSize + 1
	rawBlockVersion        = 1
	dictionaryBlockVersion = 2
	// MaxLineSize is the largest decoded line representable in either format.
	MaxLineSize = MaxBlockSize - blockHeaderSize - blockRowSize
)

// BlockInfo describes the encoded block and its size when represented as v1.
type BlockInfo struct {
	Rows, DictionaryRows int
	PackedRows           int
	DecodedSize          int
	MinTime, MaxTime     time.Time
}

// BlockPosition describes where to resume decoding. A dictionary position
// or packed position names a restart and the number of rows to skip within it.
// Positions identify rows only within the verified immutable source.
type BlockPosition struct {
	offset int64
	skip   int
}

// BlockReader holds bounded metadata for one block. Walk validates every
// record before a caller uses its positions to read the immutable source.
type BlockReader struct {
	Info       BlockInfo
	size       int64
	version    uint32
	start      BlockPosition
	dictionary []byte
	templates  []packedTemplate
	numbers    []uint64
}

// OpenBlock checks the envelope and encoded payload checksum. Call Walk to
// validate all rows and decoded sizes. The reader owns its dictionary.
func OpenBlock(b []byte) (BlockReader, error) {
	var scratch BlockScratch
	return openBlock(b, &scratch)
}

func openBlock(b []byte, scratch *BlockScratch) (BlockReader, error) {
	var r BlockReader
	if len(b) < blockHeaderSize || len(b) > MaxBlockSize ||
		binary.LittleEndian.Uint32(b[40:44]) != crc32.Checksum(b[:40], castagnoli) ||
		int(binary.LittleEndian.Uint32(b[8:12])) != len(b)-blockHeaderSize ||
		binary.LittleEndian.Uint32(b[36:40]) != crc32.Checksum(b[blockHeaderSize:], castagnoli) {
		return r, errBlock
	}
	r.size = int64(len(b))
	r.start.offset = blockHeaderSize
	r.Info.Rows = int(binary.LittleEndian.Uint32(b[4:8]))
	lo, loOK := getBlockTime(b[12:24])
	hi, hiOK := getBlockTime(b[24:36])
	if !loOK || !hiOK || hi.Before(lo) {
		return BlockReader{}, errBlock
	}
	r.Info.MinTime, r.Info.MaxTime = lo, hi
	r.version = binary.LittleEndian.Uint32(b[:4])
	switch r.version {
	case rawBlockVersion:
		r.Info.DecodedSize = len(b)
	case dictionaryBlockVersion:
		if len(b) < dictionaryStart {
			return BlockReader{}, errBlock
		}
		r.Info.DecodedSize = int(binary.LittleEndian.Uint32(b[44:48]))
		n := int(binary.LittleEndian.Uint16(b[48:50]))
		if r.Info.DecodedSize <= len(b) || n == 0 || n > maxDictionaryBytes || n > len(b)-dictionaryStart {
			return BlockReader{}, errBlock
		}
		r.start.offset = int64(dictionaryStart + n)
		r.Info.DictionaryRows = r.Info.Rows
	case packedBlockVersion, typedBlockVersion, groupedBlockVersion, archiveBlockVersion:
		if len(b) < packedPrefix {
			return BlockReader{}, errBlock
		}
		r.Info.DecodedSize = int(binary.LittleEndian.Uint32(b[44:48]))
		if r.Info.DecodedSize <= len(b) {
			return BlockReader{}, errBlock
		}
		var err error
		r.templates, r.numbers, r.start.offset, err = openPacked(b, r.version, scratch)
		if err != nil {
			return BlockReader{}, err
		}
		r.Info.PackedRows = r.Info.Rows
		r.Info.DictionaryRows = r.Info.Rows
	default:
		return BlockReader{}, errBlock
	}
	if r.Info.DecodedSize > MaxBlockSize || r.Info.Rows < 1 ||
		r.Info.Rows > (r.Info.DecodedSize-blockHeaderSize)/blockRowSize {
		return BlockReader{}, errBlock
	}
	if r.Info.DictionaryRows != 0 && r.templates == nil {
		r.dictionary = bytes.Clone(b[dictionaryStart:r.start.offset])
	}
	return r, nil
}

// BlockRecord is the exact timestamp, append ordinal and decoded line length
// of a record. Its line can be read until the next cursor advance.
type BlockRecord struct {
	Time      time.Time
	Ordinal   uint64
	LineBytes int
}

type BlockCursor struct {
	reader        *BlockReader
	source        io.ReaderAt
	next          BlockPosition
	record        BlockRecord
	hasRecord     bool
	rawLine       int64
	rawHeader     [blockRowSize]byte
	restart       decodedRestart
	dictionaryRow dictionaryRecord
	packedID      int
	packedValues  [packedSlots]uint64
	typedFields   [packedSlots]PackedField
	packedLiteral []byte
	columns       *packedReadColumns
}

// RestartBytes bounds the decoded bytes retained by a live cursor. Packed
// decoding also needs one shared PackedScratchBytes reservation per scan.
func (r *BlockReader) RestartBytes() uint64 {
	if r.version >= typedBlockVersion {
		return packedRestartBytes + packedLaneLimit*48 + 3072
	}
	if r.version == packedBlockVersion {
		return packedRestartBytes + (packedLaneLimit+128)*32 + 2048
	}
	if r.version == dictionaryBlockVersion {
		return RestartBufferBytes
	}
	return 0
}

// PackedScratchBytes covers one shared decoder and encoded restart.
const PackedScratchBytes = 512 << 10

// WithoutDictionary keeps verified block bounds and locators but discards
// reconstructible dictionary metadata. Cursors reload only the prefix from
// their verified source when they first read a row.
func (r BlockReader) WithoutDictionary() BlockReader {
	r.dictionary, r.templates, r.numbers = nil, nil, nil
	return r
}

func (c *BlockCursor) loadDictionary(scratch *BlockScratch) error {
	r := *c.reader
	size := r.start.offset
	if err := scratch.Work.Charge(uint64((size + 15) / 16)); err != nil {
		return err
	}
	if int64(cap(scratch.metadata)) < size {
		scratch.metadata = make([]byte, size)
	}
	prefix := scratch.metadata[:size]
	if err := readBlockAt(c.source, prefix, 0); err != nil {
		return err
	}
	switch r.version {
	case dictionaryBlockVersion:
		r.dictionary = bytes.Clone(prefix[dictionaryStart:])
	default:
		templates, numbers, start, err := openPacked(prefix, r.version, scratch)
		if err != nil {
			return err
		}
		if start != size {
			return errBlock
		}
		r.templates, r.numbers = templates, numbers
	}
	c.reader = &r
	return nil
}

func (r *BlockReader) Start() BlockPosition { return r.start }

func (r *BlockReader) Cursor(source io.ReaderAt, position BlockPosition) BlockCursor {
	return BlockCursor{reader: r, source: source, next: position}
}

func (c *BlockCursor) Position() BlockPosition { return c.next }

func (c *BlockCursor) AtEnd() bool { return c.next.offset == c.reader.size }

// Next advances one row. Compressed cursors require scratch, which can
// be reused sequentially across cursors. The previous record is invalidated.
func (c *BlockCursor) Next(scratch *BlockScratch) (BlockRecord, error) {
	c.hasRecord = false
	if c.AtEnd() && c.next.skip == 0 {
		return BlockRecord{}, io.EOF
	}
	if c.next.offset < 0 || c.next.offset > c.reader.size ||
		!c.reader.CanLocate(uint32(c.next.offset), uint32(c.next.skip)) {
		return BlockRecord{}, errBlock
	}
	if c.reader.Info.DictionaryRows == 0 {
		return c.nextRaw()
	}
	if scratch == nil {
		return BlockRecord{}, errBlock
	}
	if c.reader.templates == nil && c.reader.dictionary == nil {
		if err := c.loadDictionary(scratch); err != nil {
			return BlockRecord{}, err
		}
	}
	var row BlockRecord
	var err error
	if c.reader.templates != nil {
		row, err = c.nextPacked(scratch)
	} else {
		row, err = c.nextDictionary(scratch)
	}
	if err != nil {
		// Leave Position at the failed row and reload its restart on a retry.
		c.restart.rows = 0
	}
	c.hasRecord = err == nil
	return row, err
}

func (c *BlockCursor) nextRaw() (BlockRecord, error) {
	h := c.rawHeader[:]
	if c.reader.size-c.next.offset < blockRowSize {
		return BlockRecord{}, errBlock
	}
	if err := readBlockAt(c.source, h, c.next.offset); err != nil {
		return BlockRecord{}, err
	}
	c.rawLine = c.next.offset + blockRowSize
	record, err := rawRecord(h, c.reader.size-c.rawLine)
	if err != nil {
		return BlockRecord{}, err
	}
	c.next.offset = c.rawLine + int64(record.LineBytes)
	c.record = record
	c.hasRecord = true
	return record, nil
}

func rawRecord(h []byte, remaining int64) (BlockRecord, error) {
	t, ok := getBlockTime(h[:12])
	n := binary.LittleEndian.Uint32(h[20:24])
	if !ok || int64(n) > remaining {
		return BlockRecord{}, errBlock
	}
	return BlockRecord{t, binary.LittleEndian.Uint64(h[12:20]), int(n)}, nil
}

// ReadLine overwrites dst with the last record's decoded bytes. The caller
// supplies a slice of exactly the size reported by Next.
func (c *BlockCursor) ReadLine(dst []byte) error {
	if !c.hasRecord || len(dst) != c.record.LineBytes {
		return errBlock
	}
	if c.reader.templates != nil {
		c.readPackedLine(dst)
	} else if c.reader.dictionary != nil {
		c.dictionaryRow.copyLine(dst, c.record.Time)
	} else if err := readBlockAt(c.source, dst, c.rawLine); err != nil {
		return err
	}
	if !utf8.Valid(dst) {
		return errBlock
	}
	return nil
}

func readBlockAt(src io.ReaderAt, b []byte, off int64) error {
	if len(b) == 0 {
		return nil
	}
	n, err := src.ReadAt(b, off)
	if err == nil && n != len(b) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Walk verifies the complete decoded count, size, line encoding and time
// bounds. An optional callback can validate order and coverage or build seeks.
// Compressed walks require scratch. Line bytes are valid until the next callback.
func (r BlockReader) Walk(ctx context.Context, b []byte, scratch *BlockScratch, visit func(BlockPosition, BlockRecord, []byte) error) error {
	if int64(len(b)) != r.size {
		return errBlock
	}
	if r.Info.DictionaryRows == 0 {
		return r.walkRaw(ctx, b, visit)
	}
	return r.walkCompressed(ctx, b, scratch, visit)
}

// The raw in-memory path checks the original bytes directly. A malformed raw
// v1 block is rejected without allocating a cursor, line buffer or results.
func (r BlockReader) walkRaw(ctx context.Context, b []byte, visit func(BlockPosition, BlockRecord, []byte) error) error {
	p := blockHeaderSize
	var lo, hi time.Time
	for i := 0; i < r.Info.Rows; i++ {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if len(b)-p < blockRowSize {
			return errBlock
		}
		at := p + blockRowSize
		row, err := rawRecord(b[p:at], int64(len(b)-at))
		if err != nil {
			return err
		}
		end := at + row.LineBytes
		if !utf8.Valid(b[at:end]) {
			return errBlock
		}
		extendBounds(&lo, &hi, row.Time, i == 0)
		if visit != nil {
			if err := visit(BlockPosition{offset: int64(p)}, row, b[at:end]); err != nil {
				return err
			}
		}
		p = end
	}
	if p != len(b) || !lo.Equal(r.Info.MinTime) || !hi.Equal(r.Info.MaxTime) {
		return errBlock
	}
	return nil
}

func extendBounds(lo, hi *time.Time, t time.Time, first bool) {
	if first || t.Before(*lo) {
		*lo = t
	}
	if first || t.After(*hi) {
		*hi = t
	}
}

func (r BlockReader) walkCompressed(ctx context.Context, b []byte, scratch *BlockScratch, visit func(BlockPosition, BlockRecord, []byte) error) error {
	cur := r.Cursor(bytes.NewReader(b), r.Start())
	var lo, hi time.Time
	size := blockHeaderSize
	for i := 0; i < r.Info.Rows; i++ {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		pos := cur.Position()
		row, err := cur.Next(scratch)
		if err == io.EOF {
			return errBlock
		}
		if err != nil {
			return err
		}
		if row.LineBytes > r.Info.DecodedSize-size-blockRowSize {
			return errBlock
		}
		size += blockRowSize + row.LineBytes
		if cap(scratch.line) < row.LineBytes {
			scratch.line = make([]byte, row.LineBytes)
		}
		line := scratch.line[:row.LineBytes]
		if err := cur.ReadLine(line); err != nil {
			return err
		}
		extendBounds(&lo, &hi, row.Time, i == 0)
		if visit != nil {
			if err := visit(pos, row, line); err != nil {
				return err
			}
		}
	}
	if size != r.Info.DecodedSize || !cur.AtEnd() ||
		!lo.Equal(r.Info.MinTime) || !hi.Equal(r.Info.MaxTime) {
		return errBlock
	}
	return nil
}

// DecodeBlock verifies the complete block before returning any rows.
func DecodeBlock(b []byte) ([]BlockRow, error) {
	r, err := OpenBlock(b)
	if err != nil {
		return nil, err
	}
	return r.decodeRows(b)
}

func (r BlockReader) decodeRows(b []byte) ([]BlockRow, error) {
	ctx := context.Background()
	if r.Info.DictionaryRows == 0 {
		if err := r.walkRaw(ctx, b, nil); err != nil {
			return nil, err
		}
		return r.collectRows(ctx, b, nil)
	}
	var scratch BlockScratch
	if err := r.walkCompressed(ctx, b, &scratch, nil); err != nil {
		return nil, err
	}
	return r.collectRows(ctx, b, &scratch)
}

func (r BlockReader) collectRows(ctx context.Context, b []byte, scratch *BlockScratch) ([]BlockRow, error) {
	rows := make([]BlockRow, 0, r.Info.Rows)
	err := r.Walk(ctx, b, scratch, func(_ BlockPosition, row BlockRecord, line []byte) error {
		rows = append(rows, BlockRow{Row: store.Row{TS: row.Time, Line: string(line)}, Ordinal: row.Ordinal})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}
