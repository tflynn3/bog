package backup

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"

	"bog/internal/store"
	"github.com/klauspost/compress/zstd"
)

func TestOfflinePackedValidation(t *testing.T) {
	const count = 32
	ts := timeAt(t, "2030-06-05T04:03:02.001Z")
	prefix := strings.Repeat("α", 48) + " value="
	rows := make([]store.Row, count)
	ordinals := make([]int, count)
	var meta, column []byte
	for i := range rows {
		rows[i] = store.Row{TS: ts, Line: fmt.Sprintf("%s%04d", prefix, i+1)}
		ordinals[i] = i
		var sec, nano int64
		ordinal := int64(1)
		if i == 0 {
			sec, nano, ordinal = ts.Unix(), int64(ts.Nanosecond()), 0
		}
		meta = binary.AppendVarint(meta, sec)
		meta = binary.AppendVarint(meta, nano)
		meta = binary.AppendVarint(meta, ordinal)
		meta = binary.AppendUvarint(meta, 1)
		column = binary.AppendVarint(column, 1)
	}
	raw := fixtureBlock(rows, ordinals...)
	shape := append([]byte(prefix), 0xff, 9)
	dict := binary.AppendUvarint([]byte{0}, uint64(len(shape)))
	dict = append(dict, shape...)
	z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(packedWindow))
	must(t, err)
	packedDict := z.EncodeAll(dict, nil)
	must(t, z.Close())
	blockPrefix := bytes.Clone(raw[:blockHeader])
	little.PutUint32(blockPrefix[:4], 3)
	blockPrefix = binary.LittleEndian.AppendUint32(blockPrefix, uint32(len(raw)))
	blockPrefix = binary.LittleEndian.AppendUint16(blockPrefix, uint16(len(packedDict)))
	blockPrefix = binary.LittleEndian.AppendUint16(blockPrefix, uint16(len(dict)))
	blockPrefix = append(blockPrefix, packedDict...)
	makeBlock := func(group byte, lane []byte, extra bool) []byte {
		var packed []byte
		packed = binary.AppendUvarint(packed, uint64(len(meta)))
		packed = append(packed, meta...)
		packed = append(packed, 1, group)
		packed = binary.AppendUvarint(packed, uint64(len(lane)))
		packed = append(packed, lane...)
		if extra {
			packed = append(packed, 0)
		}
		b := bytes.Clone(blockPrefix)
		b = binary.LittleEndian.AppendUint16(b, uint16(len(packed)))
		b = binary.LittleEndian.AppendUint16(b, uint16(len(packed)))
		b = binary.LittleEndian.AppendUint16(b, count)
		b = append(b, packed...)
		little.PutUint32(b[8:12], uint32(len(b)-blockHeader))
		little.PutUint32(b[36:40], crc32.Checksum(b[44:], crcTable))
		little.PutUint32(b[40:44], crc32.Checksum(b[:40], crcTable))
		return b
	}
	for _, tc := range []struct {
		name  string
		group byte
		lane  []byte
		extra bool
		ok    bool
	}{
		{"valid", 1, column, false, true},
		{"unknown template", 2, column, false, false},
		{"short column", 1, column[:len(column)-1], false, false},
		{"trailing column value", 1, append(bytes.Clone(column), 0), false, false},
		{"trailing restart bytes", 1, column, true, false},
		{"noncanonical padded value", 1, binary.AppendVarint(nil, 1234), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := makeBlock(tc.group, tc.lane, tc.extra)
			info := segment{Name: "packed", Size: int64(len(block)), DecodedSize: int64(len(raw)), SHA256: digest(block)}
			var scratch dictionaryScratch
			coverage := make([]byte, count/8)
			bounds, n, err := validateBlock(t.Context(), block, info, coverage, count, &scratch)
			if !tc.ok {
				if err == nil {
					t.Fatalf("accepted invalid block with %d rows", n)
				}
				return
			}
			must(t, err)
			if n != count || !bounds.min.Equal(ts) || !bounds.max.Equal(ts) ||
				!bytes.Equal(coverage, bytes.Repeat([]byte{0xff}, count/8)) {
				t.Fatalf("offline validation returned %d rows, %+v and bitmap %x", n, bounds, coverage)
			}
		})
	}
}

func TestOfflineArchiveSharedTemplateValidation(t *testing.T) {
	prefix := []byte{'l', 'o', 'g', ' ', 0xff, 0}
	dictionary := append([]byte{1, 0, byte(len(prefix))}, prefix...)
	for _, tc := range []struct {
		name  string
		entry []byte
		ok    bool
	}{
		{"shared prefix", []byte{1, 1, 4, 3, 0xff, 0, '!'}, true},
		{"forward reference", []byte{1, 2, 4, 3, 0xff, 0, '!'}, false},
		{"prefix outside parent", []byte{1, 1, 7, 0}, false},
		{"incompatible slot kind", []byte{1, 1, 4, 2, 0xff, 32}, false},
		{"invalid UTF-8", []byte{1, 1, 4, 3, 0xff, 0, 0xc0}, false},
		{"truncated suffix", []byte{1, 1, 4, 3, 0xff, 0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := append(bytes.Clone(dictionary), tc.entry...)
			b := make([]byte, packedPrefix)
			little.PutUint32(b[:4], archivePackedVersion)
			little.PutUint16(b[48:50], uint16(len(table)))
			little.PutUint16(b[50:52], uint16(len(table)))
			b = append(b, table...)
			var scratch dictionaryScratch
			packed, err := readPackedBlock(b, &scratch)
			if !tc.ok {
				if err == nil {
					t.Fatalf("accepted corrupt archive dictionary %+v", packed.templates)
				}
				return
			}
			must(t, err)
			if got := packed.templates[2].text; got != "log \xff\x00!" {
				t.Fatalf("reconstructed template = %q", got)
			}
		})
	}
}
