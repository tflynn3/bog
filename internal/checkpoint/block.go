package checkpoint

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"time"
	"unicode/utf8"

	"bog/internal/store"
)

// MaxBlockSize includes the header and permits a line as large as a legacy batch.
const MaxBlockSize = store.MaxBatch + 68
const blockHeaderSize = 44
const blockRowSize = 24

// BlockRow carries the original zero-based append identity alongside a row.
type BlockRow struct {
	Row     store.Row
	Ordinal uint64
}

var errBlock = errors.New("invalid checkpoint block")
var minBlockTime = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
var maxBlockTime = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)

func validBlockTime(t time.Time) bool {
	return !t.Before(minBlockTime) && t.Before(maxBlockTime)
}

// EncodeBlock encodes rows in their supplied order; it does not sort or deduplicate.
func EncodeBlock(rows []BlockRow) ([]byte, error) {
	size, lo, hi, err := blockBounds(rows)
	if err != nil {
		return nil, err
	}
	return encodeRawBlock(rows, size, lo, hi), nil
}

func blockBounds(rows []BlockRow) (int, time.Time, time.Time, error) {
	if len(rows) == 0 || len(rows) > (MaxBlockSize-blockHeaderSize)/blockRowSize {
		return 0, time.Time{}, time.Time{}, errBlock
	}
	size := blockHeaderSize
	lo, hi := rows[0].Row.TS.UTC(), rows[0].Row.TS.UTC()
	for _, r := range rows {
		t := r.Row.TS.UTC() // Compare the wall-clock instants actually written to disk.
		if !validBlockTime(t) || !utf8.ValidString(r.Row.Line) || len(r.Row.Line) > MaxBlockSize-size-blockRowSize {
			return 0, time.Time{}, time.Time{}, errBlock
		}
		size += blockRowSize + len(r.Row.Line)
		if t.Before(lo) {
			lo = t
		}
		if t.After(hi) {
			hi = t
		}
	}
	return size, lo, hi, nil
}

func encodeRawBlock(rows []BlockRow, size int, lo, hi time.Time) []byte {
	b := make([]byte, size)
	p := blockHeaderSize
	for _, r := range rows {
		putBlockTime(b[p:p+12], r.Row.TS)
		binary.LittleEndian.PutUint64(b[p+12:p+20], r.Ordinal)
		binary.LittleEndian.PutUint32(b[p+20:p+24], uint32(len(r.Row.Line)))
		p += blockRowSize
		copy(b[p:], r.Row.Line)
		p += len(r.Row.Line)
	}
	sealBlock(b, rawBlockVersion, len(rows), lo, hi)
	return b
}

func sealBlock(b []byte, version uint32, count int, lo, hi time.Time) {
	binary.LittleEndian.PutUint32(b[0:4], version)
	binary.LittleEndian.PutUint32(b[4:8], uint32(count))
	binary.LittleEndian.PutUint32(b[8:12], uint32(len(b)-blockHeaderSize))
	putBlockTime(b[12:24], lo)
	putBlockTime(b[24:36], hi)
	binary.LittleEndian.PutUint32(b[36:40], crc32.Checksum(b[blockHeaderSize:], castagnoli))
	binary.LittleEndian.PutUint32(b[40:44], crc32.Checksum(b[:40], castagnoli))
}

func putBlockTime(b []byte, t time.Time) {
	binary.LittleEndian.PutUint64(b, uint64(t.Unix()))
	binary.LittleEndian.PutUint32(b[8:], uint32(t.Nanosecond()))
}
func getBlockTime(b []byte) (time.Time, bool) {
	ns := binary.LittleEndian.Uint32(b[8:])
	if ns >= 1e9 {
		return time.Time{}, false
	}
	// Check seconds before constructing a time, avoiding time.Time's wider range.
	sec := int64(binary.LittleEndian.Uint64(b))
	if sec < minBlockTime.Unix() || sec > maxBlockTime.Unix() {
		return time.Time{}, false
	}
	t := time.Unix(sec, int64(ns)).UTC()
	return t, validBlockTime(t)
}
