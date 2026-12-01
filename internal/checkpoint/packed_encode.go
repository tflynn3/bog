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

const packedCandidateBytes = 128 << 10

type packedEncoder struct {
	z       *zstd.Encoder
	encoded []byte
	writer  typedRestartWriter
}

type packedCandidate struct {
	count, id int
}

type packedValue struct {
	value uint64
	upper uint16
}

// typedShape recognizes canonical IPv4 and spans of decimal and hex digits.
// Unsupported spellings can remain template text or use the literal lane.
func typedShape(line string, shape []byte, values *[packedSlots]packedValue) ([]byte, int, bool) {
	if len(line) > 1024 {
		return nil, 0, false
	}
	slots := 0
	for i := 0; i < len(line); {
		if isDecimal(line[i]) && (i == 0 || !isDecimal(line[i-1]) && line[i-1] != '.') {
			if value, end := packedIPv4(line, i); end != i {
				if slots == len(values) {
					return nil, 0, false
				}
				values[slots] = packedValue{value: value}
				slots++
				shape = append(shape, packedMarker, typedIPv4)
				i = end
				continue
			}
		}
		prefixed := i >= 2 && line[i-2] == '0' && (line[i-1] == 'x' || line[i-1] == 'X')
		if (i == 0 || !isASCIIWord(line[i-1]) || prefixed) && isHex(line[i]) {
			end, hasLetter := i, false
			for end < len(line) && isHex(line[end]) {
				hasLetter = hasLetter || !isDecimal(line[end])
				end++
			}
			width := end - i
			if (width >= 8 && hasLetter || prefixed) && width <= 64 && (end == len(line) || !isASCIIWord(line[end])) {
				// Split longer identifiers into eight-digit words so an
				// embedded 32-bit value can share another column.
				for i < end {
					n := min(end-i, 8)
					if slots == len(values) {
						return nil, 0, false
					}
					values[slots] = scanPackedHex(line[i : i+n])
					slots++
					shape = append(shape, packedMarker, byte(typedHex+n-1))
					i += n
				}
				continue
			}
		}
		if !isDecimal(line[i]) {
			shape = append(shape, line[i])
			i++
			continue
		}
		// Let the following iteration recognize a 0x-prefixed span.
		if line[i] == '0' && i+2 < len(line) && (line[i+1] == 'x' || line[i+1] == 'X') && isHex(line[i+2]) {
			shape = append(shape, line[i:i+2]...)
			i += 2
			continue
		}
		start := i
		for i < len(line) && isDecimal(line[i]) {
			i++
		}
		width := i - start
		if width > 20 {
			shape = append(shape, line[start:i]...)
			continue
		}
		value, err := strconv.ParseUint(line[start:i], 10, 64)
		if err != nil {
			shape = append(shape, line[start:i]...)
			continue
		}
		if slots == len(values) {
			return nil, 0, false
		}
		if line[start] != '0' || width == 1 {
			width = 0
		}
		values[slots] = packedValue{value: value}
		slots++
		shape = append(shape, packedMarker, byte(width))
	}
	return shape, slots, true
}

func isDecimal(b byte) bool { return b >= '0' && b <= '9' }

func isHex(b byte) bool { return isDecimal(b) || b|32 >= 'a' && b|32 <= 'f' }

func isASCIIWord(b byte) bool { return isDecimal(b) || b|32 >= 'a' && b|32 <= 'z' }

func packedIPv4(line string, start int) (uint64, int) {
	i := start
	var ip uint64
	for octet := 0; octet < 4; octet++ {
		begin, value := i, uint64(0)
		for i < len(line) && isDecimal(line[i]) && i-begin < 3 {
			value = value*10 + uint64(line[i]-'0')
			i++
		}
		if i == begin || value > 255 || i-begin > 1 && line[begin] == '0' {
			return 0, start
		}
		ip = ip<<8 | value
		if octet == 3 {
			if i < len(line) && (isASCIIWord(line[i]) || line[i] == '.' && i+1 < len(line) && isDecimal(line[i+1])) {
				return 0, start
			}
			return ip, i
		}
		if i == len(line) || line[i] != '.' {
			return 0, start
		}
		i++
	}
	return 0, start
}

func scanPackedHex(text string) packedValue {
	var v packedValue
	for i := 0; i < len(text); i++ {
		b := text[i]
		v.value <<= 4
		v.upper <<= 1
		switch {
		case isDecimal(b):
			v.value |= uint64(b - '0')
		default:
			v.value |= uint64((b|32)-'a') + 10
			if b < 'a' {
				v.upper |= 1
			}
		}
	}
	return v
}

func (e *packedEncoder) encode(ctx context.Context, rows []BlockRow, size int, lo, hi time.Time) ([]byte, error) {
	if len(rows) < 16 {
		return nil, nil
	}
	ids, templates, dict, err := typedDictionary(ctx, rows)
	if err != nil {
		return nil, err
	}
	if e.z == nil {
		z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(packedRestartBytes),
			zstd.WithLowerEncoderMem(true), zstd.WithEncoderCRC(false))
		if err != nil {
			return nil, err
		}
		e.z = z
	}
	dst := make([]byte, packedPrefix)
	dst = append(dst, e.compress(dict)...)
	binary.LittleEndian.PutUint32(dst[44:48], uint32(size))
	binary.LittleEndian.PutUint16(dst[48:50], uint16(len(dst)-packedPrefix))
	binary.LittleEndian.PutUint16(dst[50:52], uint16(len(dict)))
	var plain [packedRestartBytes]byte
	for at := 0; at < len(rows); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk, count := e.writer.encode(rows[at:], ids, templates, plain[:0])
		if count == 0 {
			return nil, nil
		}
		payload := e.compress(chunk)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(payload)))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(chunk)))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(count))
		dst = append(dst, payload...)
		if len(dst) >= size {
			return nil, nil
		}
		at += count
	}
	sealBlock(dst, typedBlockVersion, len(rows), lo, hi)
	return dst, nil
}

func (e *packedEncoder) compress(b []byte) []byte {
	if len(b) == 0 {
		return b
	}
	e.encoded = e.z.EncodeAll(b, e.encoded[:0])
	if len(e.encoded) < len(b) {
		return e.encoded
	}
	return b
}

func typedDictionary(ctx context.Context, rows []BlockRow) (map[string]*packedCandidate, []string, []byte, error) {
	ids := make(map[string]*packedCandidate)
	var shape [2048]byte
	var values [packedSlots]packedValue
	var keyBytes int
	for i, row := range rows {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, err
			}
		}
		key, _, ok := typedShape(row.Row.Line, shape[:0], &values)
		if !ok {
			continue
		}
		if c := ids[string(key)]; c != nil {
			c.count++
		} else if len(ids) < packedCandidateLimit && keyBytes+len(key) <= packedCandidateBytes {
			ids[string(key)] = &packedCandidate{count: 1}
			keyBytes += len(key)
		}
	}
	shapes := make([]string, 0, len(ids))
	for key, candidate := range ids {
		if candidate.count > 1 {
			shapes = append(shapes, key)
		}
	}
	slices.SortFunc(shapes, func(a, b string) int {
		return cmp.Or(cmp.Compare(ids[b].count, ids[a].count), strings.Compare(a, b))
	})
	templates := []string{""}
	var dictionary []byte
	for _, key := range shapes {
		if len(dictionary)+uvarintBytes(uint64(len(key)))+len(key) > packedTemplateBytes {
			continue
		}
		ids[key].id = len(templates)
		templates = append(templates, key)
		dictionary = binary.AppendUvarint(dictionary, uint64(len(key)))
		dictionary = append(dictionary, key...)
		if len(templates) > packedTemplateLimit {
			break
		}
	}
	return ids, templates, dictionary, nil
}

type typedWriteGroup struct {
	first, last uint16 // Row links are one-based.
	slots       int
}

type typedWriteRow struct {
	start, next uint16
}

type typedRestartWriter struct {
	groups [packedTemplateLimit + 1]typedWriteGroup
	rows   [packedRestartRows]typedWriteRow
	values []packedValue
	meta   []byte
	lane   []byte
}

func (w *typedRestartWriter) encode(rows []BlockRow, ids map[string]*packedCandidate, templates []string, chunk []byte) ([]byte, int) {
	clear(w.groups[:])
	w.values, w.meta = w.values[:0], w.meta[:0]
	var shape [2048]byte
	var values [packedSlots]packedValue
	var fields [4 * binary.MaxVarintLen64]byte
	var sec, nano int64
	var ordinal uint64
	size, count, lanes, groups := 5, 0, 0, 0
	for _, row := range rows[:min(len(rows), packedRestartRows)] {
		line := row.Row.Line
		key, slots, ok := typedShape(line, shape[:0], &values)
		id := 0
		if ok {
			if c := ids[string(key)]; c != nil {
				id = c.id
			}
		}
		nextSec, nextNano := row.Row.TS.Unix(), int64(row.Row.TS.Nanosecond())
		meta := binary.AppendVarint(fields[:0], nextSec-sec)
		meta = binary.AppendVarint(meta, nextNano-nano)
		meta = binary.AppendVarint(meta, int64(row.Ordinal-ordinal))
		meta = binary.AppendUvarint(meta, uint64(id))

		growth := len(meta)
		if id == 0 {
			slots = 1
			growth += uvarintBytes(uint64(len(line))) + len(line)
		} else {
			// An absolute frame of reference always fits eight bytes per
			// value, and adds at most one byte of case bits per hex word.
			growth += 9 * slots
		}
		g := &w.groups[id]
		first := g.first == 0 && slots > 0
		if first {
			if lanes+slots > packedLaneLimit {
				break
			}
			growth += 2 + 19*slots // Group ID, lane length, base, optional case framing.
		}
		if size+growth > cap(chunk) {
			break
		}
		w.meta = append(w.meta, meta...)
		if slots > 0 {
			link := uint16(count + 1)
			w.rows[count] = typedWriteRow{start: uint16(len(w.values))}
			if first {
				g.first, g.slots = link, slots
				lanes += slots
				groups++
			} else {
				w.rows[g.last-1].next = link
			}
			g.last = link
			if id != 0 {
				w.values = append(w.values, values[:slots]...)
			}
		}
		size += growth
		count++
		sec, nano, ordinal = nextSec, nextNano, row.Ordinal
	}
	chunk = appendPackedBytes(chunk, w.meta)
	chunk = binary.AppendUvarint(chunk, uint64(groups))
	for id, g := range w.groups {
		if g.first == 0 {
			continue
		}
		chunk = binary.AppendUvarint(chunk, uint64(id))
		if id == 0 {
			literal := w.lane[:0]
			for link := g.first; link != 0; link = w.rows[link-1].next {
				line := rows[link-1].Row.Line
				literal = binary.AppendUvarint(literal, uint64(len(line)))
				literal = append(literal, line...)
			}
			chunk = appendPackedBytes(chunk, literal)
			w.lane = literal
			continue
		}
		var slot int
		for i := 0; i < len(templates[id]); i++ {
			if templates[id][i] == packedMarker {
				i++
				w.lane = w.encodeLane(g, slot, templates[id][i])
				chunk = appendPackedBytes(chunk, w.lane)
				slot++
			}
		}
	}
	return chunk, count
}

func appendPackedBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func (w *typedRestartWriter) encodeLane(g typedWriteGroup, slot int, code byte) []byte {
	var predictions [typedModeEnd]typedPrediction
	var last, seed uint64
	var withCase bool
	// Compare nearby earlier columns. The wire format allows any prior
	// slot, while the writer bounds correlation trials per value.
	from := max(0, slot-8)
	for link := g.first; link != 0; link = w.rows[link-1].next {
		at := int(w.rows[link-1].start)
		v := w.values[at+slot]
		withCase = withCase || v.upper != 0
		predictions[0].add(v.value)
		if link == g.first {
			seed = v.value
		} else {
			predictions[typedPrevious].add(zigzag(int64(v.value - last)))
		}
		last = v.value
		for i := from; i < slot; i++ {
			other := w.values[at+i].value
			predictions[typedXOR+i].add(v.value ^ other)
			predictions[typedSubtract+i].add(v.value - other)
			if v.value <= 0xffffffff {
				predictions[typedXORHigh+i].add(v.value ^ (other >> 32))
				predictions[typedXORLow+i].add(v.value ^ uint64(uint32(other)))
			}
		}
	}
	mode, size := 0, predictions[0].size()
	for i, p := range predictions[1:] {
		want := predictions[0].count
		if i+1 == typedPrevious {
			want--
		}
		if p.count == 0 || p.count != want {
			continue
		}
		n := p.size()
		if i+1 == typedPrevious {
			n += uvarintBytes(seed)
		}
		if n < size {
			mode, size = i+1, n
		}
	}
	best := predictions[mode]
	width := best.width()
	lane := append(w.lane[:0], byte(mode), byte(width))
	lane = binary.AppendUvarint(lane, best.min)
	if mode == typedPrevious {
		lane = binary.AppendUvarint(lane, seed)
	}
	valueBytes := typedByteCount(best.count, width)
	caseWidth := 0
	if withCase {
		caseWidth = int(code-typedHex) + 1
		lane[1] |= typedCase
		lane = binary.AppendUvarint(lane, uint64(valueBytes))
	}
	lane = slices.Grow(lane, valueBytes+typedByteCount(predictions[0].count, caseWidth))
	start := len(lane)
	lane = lane[:start+valueBytes+typedByteCount(predictions[0].count, caseWidth)]
	clear(lane[start:])
	data, cases := lane[start:start+valueBytes], lane[start+valueBytes:]
	last = seed
	var at, caseAt int
	for link := g.first; link != 0; link = w.rows[link-1].next {
		i := int(w.rows[link-1].start)
		v := w.values[i+slot]
		writeTypedBits(cases, caseWidth, caseAt, uint64(v.upper))
		caseAt += caseWidth
		residual := v.value
		switch {
		case mode >= typedXORLow:
			residual ^= uint64(uint32(w.values[i+mode-typedXORLow].value))
		case mode >= typedXORHigh:
			residual ^= w.values[i+mode-typedXORHigh].value >> 32
		case mode >= typedSubtract:
			residual -= w.values[i+mode-typedSubtract].value
		case mode >= typedXOR:
			residual ^= w.values[i+mode-typedXOR].value
		case mode == typedPrevious:
			if link == g.first {
				continue
			}
			residual = zigzag(int64(v.value - last))
			last = v.value
		}
		writeTypedBits(data, width, at, residual-best.min)
		at += width
	}
	return lane
}
