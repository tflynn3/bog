package checkpoint

import (
	"encoding/binary"
	"math/bits"
	"strconv"
	"time"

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
	meta    [4][]byte
	start   [packedTemplateLimit + 1]uint16
	lanes   []packedLane
	typed   []typedReadLane
	literal packedLane
	active  int
}

func (c *packedReadColumns) reset(restart []byte, templates []packedTemplate, version uint32) error {
	typed := version >= typedBlockVersion
	clear(c.start[:])
	c.active = 0
	c.literal = packedLane{}
	clear(c.typed)
	metaCount := 1
	if version >= groupedBlockVersion {
		metaCount = len(c.meta)
	}
	rest := restart
	for i := range c.meta[:metaCount] {
		meta, tail, ok := takePackedBytes(rest)
		if !ok {
			return errBlock
		}
		c.meta[i], rest = meta, tail
	}
	groups, n := binary.Uvarint(rest)
	if n <= 0 || groups > packedLaneLimit {
		return errBlock
	}
	rest = rest[n:]
	for i := uint64(0); i < groups; i++ {
		id, n := binary.Uvarint(rest)
		if n <= 0 || id >= uint64(len(templates)) || c.start[id] != 0 || templates[id].group != uint16(id) {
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
			if typed {
				if c.active == len(c.typed) {
					if c.active == cap(c.typed) {
						lanes := make([]typedReadLane, c.active, min(packedLaneLimit, max(4, 2*c.active)))
						copy(lanes, c.typed)
						c.typed = lanes
					}
					c.typed = c.typed[:c.active+1]
				}
				if id == 0 {
					c.literal = packedLane{data: data}
				} else {
					t := &templates[id]
					offset := len(restart) - len(tail) - len(data)
					if !c.typed[c.active].open(data, offset, j, t.shape[t.slots[j]+1], version >= groupedBlockVersion) {
						return errBlock
					}
				}
			} else if c.active >= len(c.lanes) {
				c.lanes = append(c.lanes, packedLane{data: data})
			} else {
				c.lanes[c.active] = packedLane{data: data}
			}
			c.active++
		}
	}
	if len(rest) != 0 {
		return errBlock
	}
	clear(c.lanes[min(len(c.lanes), c.active):])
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
	group uint16
}

func openPacked(b []byte, version uint32, scratch *BlockScratch) ([]packedTemplate, []uint64, int64, error) {
	if len(b) < packedPrefix {
		return nil, nil, 0, errBlock
	}
	typed := version >= typedBlockVersion
	n, size := int(binary.LittleEndian.Uint16(b[48:50])), int(binary.LittleEndian.Uint16(b[50:52]))
	if size > packedDictionaryBytes || n > len(b)-packedPrefix || (n == 0) != (size == 0) {
		return nil, nil, 0, errBlock
	}
	start := int64(packedPrefix + n)
	templates := []packedTemplate{{}} // Zero denotes a literal row.
	if n == 0 {
		return templates, nil, start, nil
	}
	if typed && (size > packedTemplateBytes || n > size) {
		return nil, nil, 0, errBlock
	}
	data := b[packedPrefix:start]
	if !typed || n != size {
		var err error
		data, err = scratch.inflatePacked(data, make([]byte, 0, size), size)
		if err != nil {
			return nil, nil, 0, err
		}
	}
	var numbers []uint64
	if !typed {
		count, n := binary.Uvarint(data)
		if n <= 0 || count > packedLongLimit || count > uint64((len(data)-n)/8) {
			return nil, nil, 0, errBlock
		}
		data = data[n:]
		numbers = make([]uint64, count)
		for i := range numbers {
			numbers[i] = binary.LittleEndian.Uint64(data)
			if numbers[i] < 1e9 {
				return nil, nil, 0, errBlock
			}
			data = data[8:]
		}
	}
	if len(data) > packedTemplateBytes {
		return nil, nil, 0, errBlock
	}
	budget := packedTemplateBytes
	for len(data) != 0 {
		id := uint64(len(templates))
		group := id
		if version >= groupedBlockVersion {
			var used int
			group, used = binary.Uvarint(data)
			if used <= 0 || group == 0 || group > id {
				return nil, nil, 0, errBlock
			}
			data = data[used:]
		}
		if id > packedTemplateLimit {
			return nil, nil, 0, errBlock
		}
		var shape string
		if version == archiveBlockVersion {
			var ok bool
			shape, data, ok = readArchiveTemplate(data, templates, budget)
			if !ok {
				return nil, nil, 0, errBlock
			}
			budget -= len(shape)
		} else {
			tail, rest, ok := takePackedBytes(data)
			if !ok {
				return nil, nil, 0, errBlock
			}
			shape, data = string(tail), rest
		}
		t, ok := parsePackedTemplate(shape, typed)
		if !ok {
			return nil, nil, 0, errBlock
		}
		t.group = uint16(group)
		if group != id {
			parent := &templates[group]
			if parent.group != uint16(group) || !compatiblePackedSlots(parent, &t) {
				return nil, nil, 0, errBlock
			}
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
	return c.columns.reset(data, c.reader.templates, c.reader.version)
}

func (c *BlockCursor) packedRow() (BlockRecord, error) {
	r := &c.restart
	var meta [4]uint64
	for i := range meta {
		lane := 0
		if c.reader.version >= groupedBlockVersion {
			lane = i
		}
		p := c.columns.meta[lane]
		v, n := binary.Uvarint(p)
		if n <= 0 {
			return BlockRecord{}, errBlock
		}
		meta[i], c.columns.meta[lane] = v, p[n:]
	}
	ds, dn, dOrdinal, id := unzigzag(meta[0]), unzigzag(meta[1]), unzigzag(meta[2]), meta[3]
	if ds < minBlockTime.Unix()-maxBlockTime.Unix() || ds > maxBlockTime.Unix()-minBlockTime.Unix() ||
		dn <= -1e9 || dn >= 1e9 || id >= uint64(len(c.reader.templates)) {
		return BlockRecord{}, errBlock
	}
	c.packedID = int(id)
	c.packedLiteral = nil
	tpl := &c.reader.templates[id]
	base := int(c.columns.start[tpl.group]) - 1
	length := tpl.size
	typed := c.reader.version >= typedBlockVersion
	if id == 0 {
		if base < 0 {
			return BlockRecord{}, errBlock
		}
		lane := &c.columns.literal
		if !typed {
			lane = &c.columns.lanes[base]
		}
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
			if typed {
				field, n, ok := c.columns.typed[base+i].next(r.plain, tpl.shape[slot+1], c.typedFields[:i])
				if !ok {
					return BlockRecord{}, errBlock
				}
				c.typedFields[i] = field
				length += n
				continue
			}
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
	if !validBlockTime(t) || (r.rows == 0) != (len(c.columns.meta[0]) == 0) {
		return BlockRecord{}, errBlock
	}
	if r.rows == 0 {
		for _, lane := range c.columns.meta[1:] {
			if len(lane) != 0 {
				return BlockRecord{}, errBlock
			}
		}
	}
	if r.rows == 0 && typed {
		if len(c.columns.literal.data) != 0 {
			return BlockRecord{}, errBlock
		}
		for _, lane := range c.columns.typed {
			if lane.unread || !lane.bits.done(r.plain) || !lane.cases.done(r.plain) || !lane.repeats.done(r.plain) {
				return BlockRecord{}, errBlock
			}
		}
	} else if r.rows == 0 {
		for _, lane := range c.columns.lanes[:c.columns.active] {
			if len(lane.data) != 0 {
				return BlockRecord{}, errBlock
			}
		}
	}
	return BlockRecord{t, r.ordinal, length}, nil
}

func decimalDigits(v uint64) int {
	// Estimate log10 from the bit length, then correct at the power of ten.
	// 1233/4096 approximates log10(2) for the entire uint64 range.
	p := bits.Len64(v) * 1233 >> 12
	if v < decimalPowers[p] {
		return p
	}
	return p + 1
}

var decimalPowers = [...]uint64{
	0, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000,
	10000000000, 100000000000, 1000000000000, 10000000000000, 100000000000000,
	1000000000000000, 10000000000000000, 100000000000000000, 1000000000000000000, 10000000000000000000,
}

func (c *BlockCursor) readPackedLine(dst []byte) {
	if c.packedID == 0 {
		copy(dst, c.packedLiteral)
		return
	}
	if c.reader.version >= typedBlockVersion {
		c.readTypedLine(dst)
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
