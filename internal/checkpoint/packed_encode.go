package checkpoint

import (
	"cmp"
	"context"
	"encoding/binary"
	"math/bits"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

const packedCandidateBytes = 128 << 10
const packedPipelineBytes = 512 << 10

type packedEncoder struct {
	z       *zstd.Encoder
	encoded []byte
	writer  typedRestartWriter
	plan    typedBlockPlan
	pages   [2][]byte
}

type packedCandidate struct {
	count, id int
}

type packedValue struct {
	value uint64
	upper uint16
}

// The dictionary pass caches its parsed rows for the restart writer, including
// retries at a smaller restart target. Larger blocks fall back to parsing
// once the bounded cache fills.
type typedBlockPlan struct {
	rows   []typedRowPlan
	values []packedValue
}

type typedRowPlan struct {
	candidate *packedCandidate
	start     int
	count     int
}

const (
	maxTypedPlanRows   = 24 << 10
	maxTypedPlanValues = 192 << 10
)

func (p *typedBlockPlan) reset() {
	clear(p.rows)
	p.rows = p.rows[:0]
	p.values = p.values[:0]
}

func (p *typedBlockPlan) add(i int, candidate *packedCandidate, values []packedValue) {
	if candidate == nil {
		values = nil
	}
	if len(p.rows) != i || i == maxTypedPlanRows || len(p.values)+len(values) > maxTypedPlanValues {
		return
	}
	if len(p.rows) == cap(p.rows) {
		next := make([]typedRowPlan, len(p.rows), min(maxTypedPlanRows, max(64, 2*cap(p.rows))))
		copy(next, p.rows)
		p.rows = next
	}
	if len(p.values)+len(values) > cap(p.values) {
		next := make([]packedValue, len(p.values), min(maxTypedPlanValues, max(256, 2*cap(p.values))))
		copy(next, p.values)
		p.values = next
	}
	p.rows = append(p.rows, typedRowPlan{candidate, len(p.values), len(values)})
	p.values = append(p.values, values...)
}

// typedShape recognizes canonical IPv4 and spans of decimal and hex digits.
// In archives, an eight-digit word keeps one slot type whether it has
// hexadecimal letters or only digits. Unsupported spellings stay literal.
func typedShape(line string, shape []byte, values *[packedSlots]packedValue, archive bool) ([]byte, int, bool) {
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
			if (width >= 8 && hasLetter || archive && width == 8 || prefixed) && width <= 64 && (end == len(line) || !isASCIIWord(line[end])) {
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

func (e *packedEncoder) encodeVersion(ctx context.Context, rows []BlockRow, size int, lo, hi time.Time, version uint32) ([]byte, error) {
	if len(rows) < 16 {
		return nil, nil
	}
	e.plan.reset()
	defer e.plan.reset()
	grouped := version >= groupedBlockVersion
	archive := version == archiveBlockVersion
	dictionary, err := selectTypedTemplates(ctx, rows, grouped, archive, &e.plan)
	if err != nil {
		return nil, err
	}
	return e.encodePlannedVersion(ctx, rows, size, lo, hi, version, dictionary, &e.plan)
}

func (e *packedEncoder) encodePlannedVersion(ctx context.Context, rows []BlockRow, size int, lo, hi time.Time, version uint32,
	dictionary typedTemplateSelection, plan *typedBlockPlan,
) ([]byte, error) {
	archive := version == archiveBlockVersion
	dict, err := dictionary.encode(archive)
	if err != nil {
		return nil, err
	}
	if e.z == nil {
		level := zstd.SpeedDefault
		if archive {
			// Sealed archives keep the same bytes through offload. Spend
			// more effort on their independent pages without changing
			// the restart window or the on-disk format.
			level = zstd.SpeedBetterCompression
		}
		z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(packedRestartBytes),
			zstd.WithLowerEncoderMem(true), zstd.WithEncoderCRC(false), zstd.WithEncoderLevel(level))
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
	dst, err = e.encodeRestarts(ctx, dst, rows, size, dictionary, plan, archive, size >= packedPipelineBytes && runtime.GOMAXPROCS(0) >= 4)
	if err != nil || dst == nil {
		return nil, err
	}
	sealBlock(dst, version, len(rows), lo, hi)
	return dst, nil
}

func (e *packedEncoder) encodeRestarts(ctx context.Context, dst []byte, rows []BlockRow, size int,
	dictionary typedTemplateSelection, plan *typedBlockPlan, archive, pipeline bool,
) ([]byte, error) {
	var input chan []byte
	var output chan []byte
	if pipeline {
		// The producer owns the restart writer and the worker owns the codec.
		// Keep one restart in compression and build the next in the other buffer.
		input, output = make(chan []byte), make(chan []byte, 1)
		go func() {
			defer close(output)
			for chunk := range input {
				output <- e.compress(chunk)
			}
		}()
		defer func() {
			close(input)
			// Join even if a later restart fails or the block is abandoned.
			for range output {
			}
		}()
	}
	page, pendingBytes, pendingRows := 0, 0, 0
	for at := 0; at < len(rows); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		target := packedRestartBytes
		if dictionary.grouped {
			// A bounded larger trial amortizes framing. Retry at the
			// conservative limit if the encoded columns exceed 32 KiB.
			target *= 4
		}
		plain := e.pages[page][:0]
		if plain == nil {
			plain = make([]byte, 0, packedRestartBytes)
		}
		chunk, count := e.writer.encode(rows[at:], at, plan, dictionary, plain, target, archive)
		if len(chunk) > packedRestartBytes && dictionary.grouped {
			// Scale the estimate to the observed density, then guarantee
			// progress with the worst-case budget if the trial still fails.
			target = max(packedRestartBytes, target*packedRestartBytes/len(chunk)*9/10)
			chunk, count = e.writer.encode(rows[at:], at, plan, dictionary, chunk[:0], target, archive)
			if len(chunk) > packedRestartBytes {
				chunk, count = e.writer.encode(rows[at:], at, plan, dictionary, chunk[:0], packedRestartBytes, archive)
			}
		}
		e.pages[page] = chunk[:0]
		if count == 0 || len(chunk) > packedRestartBytes {
			return nil, nil
		}
		if input == nil {
			dst = appendPackedRestart(dst, e.compress(chunk), len(chunk), count)
		} else if pendingRows != 0 {
			// Copy the previous result before the worker can reuse its
			// output buffer, and before the producer can reuse that page.
			dst = appendPackedRestart(dst, <-output, pendingBytes, pendingRows)
		}
		if len(dst) >= size {
			return nil, nil
		}
		if input != nil {
			input <- chunk
			pendingBytes, pendingRows = len(chunk), count
			page ^= 1
		}
		at += count
	}
	if pendingRows != 0 {
		dst = appendPackedRestart(dst, <-output, pendingBytes, pendingRows)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(dst) >= size {
		return nil, nil
	}
	return dst, nil
}

func appendPackedRestart(dst, payload []byte, decoded, rows int) []byte {
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(payload)))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(decoded))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(rows))
	return append(dst, payload...)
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

type typedTemplateSelection struct {
	ids       map[string]*packedCandidate
	templates []string
	groups    []uint16
	grouped   bool
}

// Select a bounded archive-wide table before encoding any value pages.
// The restart writer consumes its IDs without making page-local template choices.
func selectTypedTemplates(ctx context.Context, rows []BlockRow, grouped, archive bool, plan *typedBlockPlan) (typedTemplateSelection, error) {
	ids := make(map[string]*packedCandidate)
	var shape [2048]byte
	var values [packedSlots]packedValue
	var keyBytes int
	for i, row := range rows {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return typedTemplateSelection{}, err
			}
		}
		key, slots, ok := typedShape(row.Row.Line, shape[:0], &values, archive)
		var c *packedCandidate
		if ok {
			c = ids[string(key)]
			if c != nil {
				c.count++
			} else if len(ids) < packedCandidateLimit && keyBytes+len(key) <= packedCandidateBytes {
				c = &packedCandidate{count: 1}
				ids[string(key)] = c
				keyBytes += len(key)
			}
		}
		plan.add(i, c, values[:slots])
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
	selection := typedTemplateSelection{ids: ids, templates: []string{""}, groups: []uint16{0}, grouped: grouped}
	layouts := make(map[string]uint16)
	var dictionaryBytes int
	var layoutScratch [2048]byte
	for _, key := range shapes {
		id := uint16(len(selection.templates))
		group := id
		var layout []byte
		extra := 0
		if grouped {
			layout = packedLayout(layoutScratch[:0], key)
			if prior := layouts[string(layout)]; prior != 0 {
				group = prior
			}
			extra = uvarintBytes(uint64(group))
		}
		growth := uvarintBytes(uint64(len(key))) + len(key) + extra
		if archive {
			growth++ // Unshared entry adds a zero prefix reference.
		}
		if dictionaryBytes+growth > packedTemplateBytes {
			continue
		}
		dictionaryBytes += growth
		if grouped && group == id {
			layouts[string(layout)] = id
		}
		ids[key].id = int(id)
		selection.templates = append(selection.templates, key)
		selection.groups = append(selection.groups, group)
		if len(selection.templates) > packedTemplateLimit {
			break
		}
	}
	return selection, nil
}

func (s typedTemplateSelection) encode(archive bool) ([]byte, error) {
	var dictionary []byte
	for id := 1; id < len(s.templates); id++ {
		shape := s.templates[id]
		if s.grouped {
			dictionary = binary.AppendUvarint(dictionary, uint64(s.groups[id]))
		}
		if archive {
			dictionary = appendArchiveTemplate(dictionary, s, id)
		} else {
			dictionary = binary.AppendUvarint(dictionary, uint64(len(shape)))
			dictionary = append(dictionary, shape...)
		}
	}
	if len(dictionary) > packedTemplateBytes {
		return nil, errBlock
	}
	return dictionary, nil
}

// Similar templates share value columns across changes in literal words.
// Punctuation distinguishes layouts, while decimal padding remains a
// property of the exact template chosen for each row.
func packedLayout(dst []byte, shape string) []byte {
	for i := 0; i < len(shape); {
		b := shape[i]
		i++
		switch {
		case b == packedMarker:
			code := shape[i]
			if code <= 20 {
				code = 0
			}
			dst = append(dst, b, code)
			i++
		case b|32 >= 'a' && b|32 <= 'z':
			dst = append(dst, 'a')
			for i < len(shape) && shape[i]|32 >= 'a' && shape[i]|32 <= 'z' {
				i++
			}
		default:
			dst = append(dst, b)
		}
	}
	return dst
}

type typedWriteGroup struct {
	first, last uint16 // Row links are one-based.
	slots       int
	wideSlots   uint32 // Slots with at least one value above 32 bits.
}

type typedWriteRow struct {
	start, next uint16
}

type typedRestartWriter struct {
	groups   [packedTemplateLimit + 1]typedWriteGroup
	rows     [packedRestartRows]typedWriteRow
	values   []packedValue
	meta     []byte
	metadata [4][]byte
	lane     []byte
}

func (w *typedRestartWriter) encode(rows []BlockRow, firstRow int, plan *typedBlockPlan, table typedTemplateSelection, chunk []byte, target int, archive bool) ([]byte, int) {
	clear(w.groups[:])
	w.values, w.meta = w.values[:0], w.meta[:0]
	for i := range w.metadata {
		w.metadata[i] = w.metadata[i][:0]
	}
	var shape [2048]byte
	var values [packedSlots]packedValue
	var sec, nano int64
	var ordinal uint64
	size, count, lanes, groups := 14, 0, 0, 0
	for i, row := range rows[:min(len(rows), packedRestartRows)] {
		line := row.Row.Line
		id, slots := 0, 0
		var parsed []packedValue
		if at := firstRow + i; at < len(plan.rows) {
			p := plan.rows[at]
			if p.candidate != nil {
				id, slots = p.candidate.id, p.count
				parsed = plan.values[p.start : p.start+p.count]
			}
		} else {
			key, count, ok := typedShape(line, shape[:0], &values, archive)
			if ok {
				if c := table.ids[string(key)]; c != nil {
					id, slots = c.id, count
					parsed = values[:count]
				}
			}
		}
		nextSec, nextNano := row.Row.TS.Unix(), int64(row.Row.TS.Nanosecond())
		meta := [4]uint64{zigzag(nextSec - sec), zigzag(nextNano - nano), zigzag(int64(row.Ordinal - ordinal)), uint64(id)}
		growth := 0
		for _, v := range meta {
			growth += uvarintBytes(v)
		}
		if id == 0 {
			slots = 1
			growth += uvarintBytes(uint64(len(line))) + len(line)
		} else {
			// An absolute frame of reference always fits eight bytes per
			// value, and adds at most one byte of case bits per hex word.
			growth += 9 * slots
		}
		g := &w.groups[table.groups[id]]
		first := g.first == 0 && slots > 0
		if first {
			if lanes+slots > packedLaneLimit {
				break
			}
			growth += 2 + 19*slots // Group ID, lane length, base, optional case framing.
		}
		if size+growth > target {
			break
		}
		for i, v := range meta {
			if table.grouped {
				w.metadata[i] = binary.AppendUvarint(w.metadata[i], v)
			} else {
				w.meta = binary.AppendUvarint(w.meta, v)
			}
		}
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
				for slot, value := range parsed {
					if value.value>>32 != 0 {
						g.wideSlots |= 1 << slot
					}
				}
				w.values = append(w.values, parsed...)
			}
		}
		size += growth
		count++
		sec, nano, ordinal = nextSec, nextNano, row.Ordinal
	}
	if table.grouped {
		for _, column := range w.metadata {
			chunk = appendPackedBytes(chunk, column)
		}
	} else {
		chunk = appendPackedBytes(chunk, w.meta)
	}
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
		for i := 0; i < len(table.templates[id]); i++ {
			if table.templates[id][i] == packedMarker {
				i++
				w.lane = w.encodeLane(g, slot, table.templates[id][i], table.grouped)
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

func (w *typedRestartWriter) encodeLane(g typedWriteGroup, slot int, code byte, grouped bool) []byte {
	var predictions [typedModeEnd]typedPrediction
	var sparse [packedSlots + 1]sparsePrediction
	for i := range sparse {
		sparse[i].all = ^uint64(0)
	}
	var last, seed uint64
	var withCase bool
	var repeats int
	// Compare nearby earlier columns. The wire format allows any prior
	// slot, while the writer bounds correlation trials per value.
	from := max(0, slot-8)
	var splitPredictors uint32
	if g.wideSlots&(1<<slot) == 0 {
		// A split predictor requires a 32-bit target in every row.
		// For narrow predictors, high is identical to the absolute lane
		// and low is identical to the full XOR. Those earlier modes win ties.
		splitPredictors = g.wideSlots & ((1<<slot - 1) &^ (1<<from - 1))
	}
	for link := g.first; link != 0; link = w.rows[link-1].next {
		at := int(w.rows[link-1].start)
		v := w.values[at+slot]
		withCase = withCase || v.upper != 0
		predictions[0].add(v.value)
		if grouped {
			sparse[0].add(v.value)
		}
		if link == g.first {
			seed = v.value
		} else {
			predictions[typedPrevious].add(zigzag(int64(v.value - last)))
			if v.value == last {
				repeats++
			}
		}
		last = v.value
		for i := from; i < slot; i++ {
			other := w.values[at+i].value
			x := v.value ^ other
			predictions[typedXOR+i].add(x)
			if grouped {
				sparse[i+1].add(x)
			}
			predictions[typedSubtract+i].add(v.value - other)
		}
		for split := splitPredictors; split != 0; split &= split - 1 {
			i := bits.TrailingZeros32(split)
			other := w.values[at+i].value
			predictions[typedXORHigh+i].add(v.value ^ (other >> 32))
			predictions[typedXORLow+i].add(v.value ^ uint64(uint32(other)))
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
	wireWidth := width
	var mask, low uint64
	if grouped {
		lowWidth := bits.Len64(sparse[0].any)
		low = 1<<lowWidth - 1
		for i := 0; i <= slot; i++ {
			if i != 0 && i <= from {
				continue
			}
			p := sparse[i]
			base, varying := p.all&low, (p.any^p.all)&low
			nBits := bits.OnesCount64(varying)
			count := predictions[0].count
			sparseMode := typedSparse + i
			header := uvarintBytes(base) + uvarintBytes(varying)
			n := typedByteCount(count, nBits) + header
			nRepeat := typedByteCount(count-repeats, nBits) + header
			bitmapBytes := typedByteCount(count, 1)
			nRepeat += uvarintBytes(uint64(bitmapBytes)) + bitmapBytes
			if nRepeat < n {
				sparseMode, n, count = typedRepeat+i, nRepeat, count-repeats
			}
			if n < size && maskRuns(varying) <= 8 {
				mode, size, mask, width = sparseMode, n, varying, nBits
				best.min, best.count = base, count
				wireWidth = 0
				if i != 0 {
					wireWidth = lowWidth
				}
			}
		}
	}
	lane := append(w.lane[:0], byte(mode), byte(wireWidth))
	lane = binary.AppendUvarint(lane, best.min)
	if mode >= typedSparse {
		lane = binary.AppendUvarint(lane, mask)
	} else if mode == typedPrevious {
		lane = binary.AppendUvarint(lane, seed)
	}
	valueBytes := typedByteCount(best.count, width)
	repeatBytes := 0
	if mode >= typedRepeat {
		repeatBytes = typedByteCount(predictions[0].count, 1)
		lane = binary.AppendUvarint(lane, uint64(repeatBytes))
	}
	repeatStart := len(lane)
	lane = append(lane, make([]byte, repeatBytes)...)
	caseWidth := 0
	if withCase {
		caseWidth = int(code-typedHex) + 1
		lane[1] |= typedCase
		lane = binary.AppendUvarint(lane, uint64(valueBytes))
	}
	if valueBytes == 0 && caseWidth == 0 && repeatBytes == 0 {
		// The lane header already carries every value, including a
		// constant residual against another column or the previous row.
		return lane
	}
	lane = slices.Grow(lane, valueBytes+typedByteCount(predictions[0].count, caseWidth))
	start := len(lane)
	lane = lane[:start+valueBytes+typedByteCount(predictions[0].count, caseWidth)]
	clear(lane[start:])
	data, cases := lane[start:start+valueBytes], lane[start+valueBytes:]
	repeat := lane[repeatStart : repeatStart+repeatBytes]
	last = seed
	var at, caseAt, repeatAt int
	for link := g.first; link != 0; link = w.rows[link-1].next {
		i := int(w.rows[link-1].start)
		v := w.values[i+slot]
		writeTypedBits(cases, caseWidth, caseAt, uint64(v.upper))
		caseAt += caseWidth
		residual := v.value
		if mode >= typedSparse {
			predictor := mode
			if mode >= typedRepeat {
				predictor -= typedRepeat - typedSparse
				repeated := repeatAt != 0 && v.value == last
				last = v.value
				if repeated {
					writeTypedBits(repeat, 1, repeatAt, 1)
				}
				repeatAt++
				if repeated {
					continue
				}
			}
			if predictor != typedSparse {
				residual ^= w.values[i+predictor-typedSparse-1].value & low
			}
			writeTypedBits(data, width, at, gatherPackedBits(residual, mask))
			at += width
			continue
		}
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
