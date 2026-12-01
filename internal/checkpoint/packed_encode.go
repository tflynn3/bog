package checkpoint

import (
	"cmp"
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

type packedEncoder struct {
	z       *zstd.Encoder
	encoded []byte
	columns packedColumns
}

type packedCandidate struct {
	count int
	id    uint64
}

// packedShape leaves the non-numeric text in place and marks decimal spans.
// Long spans remain literal so conversion never overflows. Widths preserve
// leading zeros without requiring a second copy of the decimal text.
func packedShape(line string, shape []byte, values *[packedSlots]uint64) ([]byte, int, bool) {
	if len(line) > 1024 {
		return nil, 0, false
	}
	n := 0
	for i := 0; i < len(line); {
		start := i
		for i < len(line) && line[i] >= '0' && line[i] <= '9' {
			i++
		}
		width := i - start
		if width == 0 {
			shape = append(shape, line[i])
			i++
		} else {
			var value uint64
			if width < 19 {
				for j := start; j < i; j++ {
					value = 10*value + uint64(line[j]-'0')
				}
			} else {
				var err error
				value, err = strconv.ParseUint(line[start:i], 10, 64)
				if width > 20 || err != nil {
					shape = append(shape, line[start:i]...)
					continue
				}
			}
			if n == len(values) {
				return nil, 0, false
			}

			if width > 1 && line[start] == '0' {
				width = int(1 | width<<1)
			} else {
				width = 0
			}
			values[n] = value
			if value >= 1e9 {
				width |= packedLongFlag
			}
			shape = append(shape, packedMarker, byte(width))
			n++
		}
	}
	return shape, n, true
}

func (e *packedEncoder) encode(ctx context.Context, rows []BlockRow, size int, lo, hi time.Time) ([]byte, error) {
	// The raw envelope is already small for a handful of rows.
	if len(rows) < 16 {
		return nil, nil
	}
	if e.z == nil {
		z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(64<<10),
			zstd.WithEncoderLevel(zstd.SpeedBestCompression), zstd.WithEncoderCRC(false))
		if err != nil {
			return nil, err
		}
		e.z = z
	}
	candidates := make(map[string]packedCandidate)
	var shape [2048]byte
	var values [packedSlots]uint64
	longIDs := make(map[uint64]uint64)
	var longValues []uint64
	for i, row := range rows {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		key, slots, ok := packedShape(row.Row.Line, shape[:0], &values)
		if !ok {
			continue
		}
		c, found := candidates[string(key)]
		if found || len(candidates) < packedCandidateLimit {
			c.count++
			candidates[string(key)] = c
		}
		for _, value := range values[:slots] {
			if value >= 1e9 && len(longValues) < packedLongLimit && longIDs[value] == 0 {
				longValues = append(longValues, value)
				longIDs[value] = uint64(len(longValues))
			}
		}
	}
	shapes := make([]string, 0, len(candidates))
	for key, candidate := range candidates {
		if candidate.count > 1 {
			shapes = append(shapes, key)
		}
	}
	slices.SortFunc(shapes, func(a, b string) int {
		return cmp.Or(cmp.Compare(candidates[b].count, candidates[a].count), strings.Compare(a, b))
	})
	var dictionary []byte
	if len(shapes) != 0 {
		dictionary = binary.AppendUvarint(dictionary, uint64(len(longValues)))
		for _, v := range longValues {
			dictionary = binary.LittleEndian.AppendUint64(dictionary, v)
		}
		dictionaryEnd := len(dictionary) + packedTemplateBytes
		var templates uint64
		for _, key := range shapes {
			if len(dictionary)+len(key)+2 > dictionaryEnd {
				continue
			}
			templates++
			c := candidates[key]
			c.id = templates
			candidates[key] = c
			dictionary = binary.AppendUvarint(dictionary, uint64(len(key)))
			dictionary = append(dictionary, key...)
			if templates == packedTemplateLimit {
				break
			}
		}
	}
	dst := make([]byte, packedPrefix)
	if len(dictionary) != 0 {
		dst = e.z.EncodeAll(dictionary, dst)
	}
	binary.LittleEndian.PutUint32(dst[44:48], uint32(size))
	binary.LittleEndian.PutUint16(dst[48:50], uint16(len(dst)-packedPrefix))
	binary.LittleEndian.PutUint16(dst[50:52], uint16(len(dictionary)))
	var plain [packedRestartBytes]byte
	for at := 0; at < len(rows); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk, count := e.columns.encode(rows[at:], candidates, longIDs, plain[:0])
		if count == 0 {
			return nil, nil
		}
		e.encoded = e.z.EncodeAll(chunk, e.encoded[:0])
		payload := e.encoded
		if len(payload) >= len(chunk) {
			payload = chunk
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(payload)))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(chunk)))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(count))
		dst = append(dst, payload...)
		if len(dst) >= size {
			return nil, nil
		}
		at += count
	}
	sealBlock(dst, packedBlockVersion, len(rows), lo, hi)
	return dst, nil
}

type packedColumns struct {
	start [packedTemplateLimit + 1]uint16
	lanes [packedLaneLimit]packedLane
	meta  []byte
}

type packedGroup struct {
	id, lanes int
}

func (c *packedColumns) encode(rows []BlockRow, ids map[string]packedCandidate, longIDs map[uint64]uint64, chunk []byte) ([]byte, int) {
	clear(c.start[:])
	c.meta = c.meta[:0]
	var sec, nano int64
	var ordinal uint64
	var shape [2048]byte
	var values [packedSlots]uint64
	var fields [4 * binary.MaxVarintLen64]byte
	var valueData [packedSlots][2 * binary.MaxVarintLen64]byte
	var offsets [packedSlots]int
	var groups [packedLaneLimit]packedGroup
	laneCount, groupCount := 0, 0
	// Two bounded uvarints prefix the timestamp and template-ID stream.
	size := 5
	count := 0
	for _, row := range rows[:min(len(rows), packedRestartRows)] {
		ts := row.Row.TS
		nextSec, nextNano := ts.Unix(), int64(ts.Nanosecond())
		meta := binary.AppendVarint(fields[:0], nextSec-sec)
		meta = binary.AppendVarint(meta, nextNano-nano)
		meta = binary.AppendVarint(meta, int64(row.Ordinal-ordinal))
		line := row.Row.Line
		key, slots, ok := packedShape(line, shape[:0], &values)
		id := 0
		if ok {
			id = int(ids[string(key)].id)
		}
		if id == 0 {
			slots = 1
			values[0] = uint64(len(line))
		}
		meta = binary.AppendUvarint(meta, uint64(id))
		base := int(c.start[id]) - 1
		growth := len(meta)
		if base < 0 && slots > 0 {
			if laneCount+slots > len(c.lanes) {
				break
			}
			base = laneCount
			// Two bytes for the template ID and three per bounded length.
			growth += 2 + 3*slots
			for i := range c.lanes[base : base+slots] {
				lane := &c.lanes[base+i]
				lane.data, lane.value = lane.data[:0], 0
			}
		}
		for i, v := range values[:slots] {
			var encoded []byte
			if id == 0 {
				encoded = binary.AppendUvarint(valueData[i][:0], v)
				growth += len(line)
			} else {
				value := v
				if v >= 1e9 {
					value = longIDs[v]
				}
				encoded = binary.AppendVarint(valueData[i][:0], int64(value-c.lanes[base+i].value))
				if value != v && value == 0 {
					encoded = binary.AppendUvarint(encoded, v)
				}
				values[i] = value
			}
			offsets[i] = len(encoded)
			growth += len(encoded)
		}
		if size+growth > cap(chunk) {
			break
		}
		if c.start[id] == 0 && slots > 0 {
			c.start[id] = uint16(base + 1)
			groups[groupCount] = packedGroup{id, slots}
			groupCount++
			laneCount += slots
		}
		c.meta = append(c.meta, meta...)
		for i, v := range values[:slots] {
			lane := &c.lanes[base+i]
			lane.data = append(lane.data, valueData[i][:offsets[i]]...)
			lane.value = v
		}
		if id == 0 {
			c.lanes[base].data = append(c.lanes[base].data, line...)
		}
		sec, nano, ordinal = nextSec, nextNano, row.Ordinal
		size += growth
		count++
	}
	chunk = binary.AppendUvarint(chunk, uint64(len(c.meta)))
	chunk = append(chunk, c.meta...)
	chunk = binary.AppendUvarint(chunk, uint64(groupCount))
	for _, g := range groups[:groupCount] {
		chunk = binary.AppendUvarint(chunk, uint64(g.id))
		base := int(c.start[g.id]) - 1
		for _, lane := range c.lanes[base : base+g.lanes] {
			chunk = binary.AppendUvarint(chunk, uint64(len(lane.data)))
			chunk = append(chunk, lane.data...)
		}
	}
	return chunk, count
}
