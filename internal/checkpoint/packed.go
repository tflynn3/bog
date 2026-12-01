package checkpoint

import (
	"encoding/binary"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

const (
	packedWindowBytes     = 64 << 10
	packedBlockVersion    = 3
	packedPrefix          = blockHeaderSize + 8
	packedRestartBytes    = 32 << 10
	packedRestartRows     = 2048
	packedTemplateBytes   = 24 << 10
	packedLongLimit       = 4096
	packedLongFlag        = 64
	packedDictionaryBytes = packedTemplateBytes + 8*packedLongLimit + 2
	packedTemplateLimit   = 512
	packedCandidateLimit  = 2048
	packedSlots           = 32
	packedLaneLimit       = 512
	packedMarker          = 0xff // Cannot occur in valid UTF-8.
)

type packedLane struct {
	data  []byte
	value uint64
}

type packedReadColumns struct {
	meta   []byte
	start  [packedTemplateLimit + 1]uint16
	lanes  []packedLane
	active int
}

func (c *packedReadColumns) reset(data []byte, templates []packedTemplate) error {
	clear(c.start[:])
	c.active = 0
	meta, rest, ok := takePackedBytes(data)
	if !ok {
		return errBlock
	}
	c.meta = meta
	groups, n := binary.Uvarint(rest)
	if n <= 0 || groups > packedLaneLimit {
		return errBlock
	}
	rest = rest[n:]
	for i := uint64(0); i < groups; i++ {
		id, n := binary.Uvarint(rest)
		if n <= 0 || id >= uint64(len(templates)) || c.start[id] != 0 {
			return errBlock
		}
		rest = rest[n:]
		slots := len(templates[id].slots)
		if id == 0 {
			slots = 1
		}
		if slots == 0 || c.active+slots > packedLaneLimit {
			return errBlock
		}
		c.start[id] = uint16(c.active + 1)
		for j := 0; j < slots; j++ {
			data, tail, ok := takePackedBytes(rest)
			if !ok || len(data) == 0 {
				return errBlock
			}
			rest = tail
			lane := packedLane{data: data}
			if c.active == len(c.lanes) {
				c.lanes = append(c.lanes, lane)
			} else {
				c.lanes[c.active] = lane
			}
			c.active++
		}
	}
	if len(rest) != 0 {
		return errBlock
	}
	clear(c.lanes[c.active:])
	return nil
}

func takePackedBytes(p []byte) (data, rest []byte, ok bool) {
	length, n := binary.Uvarint(p)
	if n <= 0 || length > uint64(len(p)-n) {
		return nil, nil, false
	}
	end := n + int(length)
	return p[n:end], p[end:], true
}

type packedTemplate struct {
	shape string
	slots []uint16
	size  int
}

func openPacked(b []byte, scratch *BlockScratch) ([]packedTemplate, []uint64, int64, error) {
	if len(b) < packedPrefix {
		return nil, nil, 0, errBlock
	}
	n, size := int(binary.LittleEndian.Uint16(b[48:50])), int(binary.LittleEndian.Uint16(b[50:52]))
	if size > packedDictionaryBytes || n > len(b)-packedPrefix || (n == 0) != (size == 0) {
		return nil, nil, 0, errBlock
	}
	start := int64(packedPrefix + n)
	templates := []packedTemplate{{}} // Zero denotes a literal row.
	if n == 0 {
		return templates, nil, start, nil
	}
	data, err := scratch.inflatePacked(b[packedPrefix:start], make([]byte, 0, size), size)
	if err != nil {
		return nil, nil, 0, err
	}
	count, n := binary.Uvarint(data)
	if n <= 0 || count > packedLongLimit || count > uint64((len(data)-n)/8) {
		return nil, nil, 0, errBlock
	}
	data = data[n:]
	numbers := make([]uint64, count)
	for i := range numbers {
		numbers[i] = binary.LittleEndian.Uint64(data)
		if numbers[i] < 1e9 {
			return nil, nil, 0, errBlock
		}
		data = data[8:]
	}
	if len(data) > packedTemplateBytes {
		return nil, nil, 0, errBlock
	}
	for len(data) != 0 {
		length, used := binary.Uvarint(data)
		if used <= 0 || length > uint64(len(data)-used) || len(templates) > packedTemplateLimit {
			return nil, nil, 0, errBlock
		}
		data = data[used:]
		shape := string(data[:length])
		data = data[length:]
		t := packedTemplate{shape: shape, size: len(shape)}
		for offset := 0; ; {
			part := shape[offset:]
			i := strings.IndexByte(part, packedMarker)
			if i < 0 {
				if !utf8.ValidString(part) {
					return nil, nil, 0, errBlock
				}
				break
			}
			if i+1 == len(part) || len(t.slots) == packedSlots || !utf8.ValidString(part[:i]) {
				return nil, nil, 0, errBlock
			}
			w := part[i+1] &^ packedLongFlag
			if w != 0 && (w&1 == 0 || w>>1 < 2 || w>>1 > 20) {
				return nil, nil, 0, errBlock
			}
			t.slots = append(t.slots, uint16(offset+i))
			t.size -= 2
			offset += i + 2
		}
		templates = append(templates, t)
	}
	return templates, numbers, start, nil
}

func (s *BlockScratch) inflatePacked(src, dst []byte, size int) ([]byte, error) {
	if s.zstd == nil {
		z, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(packedWindowBytes),
			zstd.WithDecoderMaxMemory(packedWindowBytes), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return nil, err
		}
		s.zstd = z
	}
	out, err := s.zstd.DecodeAll(src, dst[:0])
	if err != nil || len(out) != size {
		return nil, errBlock
	}
	return out, nil
}

func (c *BlockCursor) nextPacked(s *BlockScratch) (BlockRecord, error) {
	r := &c.restart
	if r.rows == 0 {
		if err := c.loadPackedRestart(s); err != nil {
			return BlockRecord{}, err
		}
		if err := s.Work.Charge(uint64(c.next.skip)); err != nil {
			return BlockRecord{}, err
		}
		for i := 0; i < c.next.skip; i++ {
			if _, err := c.packedRow(); err != nil {
				return BlockRecord{}, err
			}
		}
	}
	row, err := c.packedRow()
	if err != nil {
		return BlockRecord{}, err
	}
	c.record = row
	c.next.skip++
	if r.rows == 0 {
		c.next = BlockPosition{offset: r.next}
	}
	return row, nil
}

func (c *BlockCursor) loadPackedRestart(s *BlockScratch) error {
	var h [restartHeaderSize]byte
	if c.reader.size-c.next.offset < restartHeaderSize {
		return errBlock
	}
	if err := readBlockAt(c.source, h[:], c.next.offset); err != nil {
		return err
	}
	n, size, rows := int(binary.LittleEndian.Uint16(h[:2])), int(binary.LittleEndian.Uint16(h[2:4])), int(binary.LittleEndian.Uint16(h[4:]))
	offset := c.next.offset + restartHeaderSize
	if n < 1 || n > size || size > packedRestartBytes || int64(n) > c.reader.size-offset ||
		rows < 1 || rows > packedRestartRows || size < 4*rows || c.next.skip >= rows || c.next.skip < 0 {
		return errBlock
	}
	// Column restarts cover many raw rows. Charge compact bytes in
	// groups of sixteen, then charge skipped rows and candidate bytes.
	if err := s.Work.Charge(uint64((n + size + 15) / 16)); err != nil {
		return err
	}
	data := c.restart.plain
	if cap(data) < size {
		data = make([]byte, size)
	}
	data = data[:size]
	if n == size {
		if err := readBlockAt(c.source, data, offset); err != nil {
			return err
		}
	} else {
		if cap(s.encoded) < n {
			s.encoded = make([]byte, packedRestartBytes)
		}
		if err := readBlockAt(c.source, s.encoded[:n], offset); err != nil {
			return err
		}
		var err error
		data, err = s.inflatePacked(s.encoded[:n], data, size)
		if err != nil {
			return err
		}
	}
	c.restart = decodedRestart{plain: data, next: offset + int64(n), rows: rows}
	if c.columns == nil {
		c.columns = new(packedReadColumns)
	}
	return c.columns.reset(data, c.reader.templates)
}

func (c *BlockCursor) packedRow() (BlockRecord, error) {
	r := &c.restart
	p := c.columns.meta
	ds, n := binary.Varint(p)
	if n <= 0 || ds < minBlockTime.Unix()-maxBlockTime.Unix() || ds > maxBlockTime.Unix()-minBlockTime.Unix() {
		return BlockRecord{}, errBlock
	}
	p = p[n:]
	dn, n := binary.Varint(p)
	if n <= 0 || dn <= -1e9 || dn >= 1e9 {
		return BlockRecord{}, errBlock
	}
	p = p[n:]
	dOrdinal, n := binary.Varint(p)
	if n <= 0 {
		return BlockRecord{}, errBlock
	}
	p = p[n:]
	id, n := binary.Uvarint(p)
	if n <= 0 || id >= uint64(len(c.reader.templates)) {
		return BlockRecord{}, errBlock
	}
	p = p[n:]
	c.packedID = int(id)
	c.packedLiteral = nil
	tpl := &c.reader.templates[id]
	base := int(c.columns.start[id]) - 1
	length := tpl.size
	if id == 0 {
		if base < 0 {
			return BlockRecord{}, errBlock
		}
		lane := &c.columns.lanes[base]
		data, rest, ok := takePackedBytes(lane.data)
		if !ok {
			return BlockRecord{}, errBlock
		}
		c.packedLiteral, lane.data, length = data, rest, len(data)
	} else if len(tpl.slots) != 0 {
		if base < 0 {
			return BlockRecord{}, errBlock
		}
		for i, slot := range tpl.slots {
			flags := tpl.shape[slot+1]
			width := (flags &^ packedLongFlag) >> 1
			lane := &c.columns.lanes[base+i]
			delta, n := binary.Varint(lane.data)
			if n <= 0 {
				return BlockRecord{}, errBlock
			}
			v := lane.value + uint64(delta)
			lane.data, lane.value = lane.data[n:], v
			if flags&packedLongFlag != 0 {
				switch {
				case v == 0:
					v, n = binary.Uvarint(lane.data)
					if n <= 0 || v < 1e9 {
						return BlockRecord{}, errBlock
					}
					lane.data = lane.data[n:]
				case v <= uint64(len(c.reader.numbers)):
					v = c.reader.numbers[v-1]
				default:
					return BlockRecord{}, errBlock
				}
			} else if v >= 1e9 {
				return BlockRecord{}, errBlock
			}
			digits := decimalDigits(v)
			if width != 0 && digits >= int(width) {
				return BlockRecord{}, errBlock
			}
			length += max(digits, int(width))
			c.packedValues[i] = v
		}
	}

	r.sec, r.nano, r.ordinal = r.sec+ds, r.nano+dn, r.ordinal+uint64(dOrdinal)
	if r.sec < minBlockTime.Unix() || r.sec > maxBlockTime.Unix() || r.nano < 0 || r.nano >= 1e9 {
		return BlockRecord{}, errBlock
	}
	t := time.Unix(r.sec, r.nano).UTC()
	r.rows--
	c.columns.meta = p
	if !validBlockTime(t) || (r.rows == 0) != (len(p) == 0) {
		return BlockRecord{}, errBlock
	}
	if r.rows == 0 {
		for _, lane := range c.columns.lanes[:c.columns.active] {
			if len(lane.data) != 0 {
				return BlockRecord{}, errBlock
			}
		}
	}
	return BlockRecord{t, r.ordinal, length}, nil
}

func decimalDigits(v uint64) int {
	n := 1
	for v >= 10 {
		v /= 10
		n++
	}
	return n
}

func (c *BlockCursor) readPackedLine(dst []byte) {
	if c.packedID == 0 {
		copy(dst, c.packedLiteral)
		return
	}
	t := &c.reader.templates[c.packedID]
	var digits [20]byte
	line := dst[:0]
	var start uint16
	for i, slot := range t.slots {
		width := int((t.shape[slot+1] &^ packedLongFlag) >> 1)
		line = append(line, t.shape[start:slot]...)
		start = slot + 2
		value := strconv.AppendUint(digits[:0], c.packedValues[i], 10)
		for j := len(value); j < width; j++ {
			line = append(line, '0')
		}
		line = append(line, value...)
	}
	copy(dst[len(line):], t.shape[start:])
}
