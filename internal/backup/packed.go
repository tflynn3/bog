package backup

import (
	"encoding/binary"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

// Independent reader for the v3 through v6 formats in checkpoint/BLOCK_FORMAT.md.
const (
	packedVersion        = 3
	groupedPackedVersion = 5
	archivePackedVersion = 6
	packedPrefix         = blockHeader + 8
	packedWindow         = 64 << 10
	packedRestartLimit   = 32 << 10
	packedLaneLimit      = 512
	packedLargeSlot      = 64
	packedSlotLimit      = 32
)

type packedBlock struct {
	templates []packedShape
	numbers   []uint64
	start     int64
	typed     bool
	grouped   bool
}

type packedShape struct {
	text  string
	slots int
	group int
}

func readPackedBlock(b []byte, scratch *dictionaryScratch) (packedBlock, error) {
	if len(b) < packedPrefix {
		return packedBlock{}, corrupt("truncated packed block prefix")
	}
	n, size := int(little.Uint16(b[48:50])), int(little.Uint16(b[50:52]))
	start := packedPrefix + n
	if size > (24<<10)+(8*4096)+2 || start > len(b) || (n == 0) != (size == 0) {
		return packedBlock{}, corrupt("invalid packed template lengths")
	}
	version := little.Uint32(b[:4])
	p := packedBlock{templates: []packedShape{{slots: 1}}, start: int64(start), typed: version >= typedPackedVersion, grouped: version >= groupedPackedVersion}
	if n == 0 {
		return p, nil
	}
	if p.typed && (size > 24<<10 || n > size) {
		return packedBlock{}, corrupt("invalid typed template lengths")
	}
	plain := b[packedPrefix:start]
	if !p.typed || n != size {
		var err error
		plain, err = scratch.inflatePacked(plain, make([]byte, 0, size), size)
		if err != nil {
			return packedBlock{}, err
		}
	}
	if !p.typed {
		count, used := binary.Uvarint(plain)
		if used <= 0 || count > 4096 || count > uint64((len(plain)-used)/8) {
			return packedBlock{}, corrupt("invalid packed number dictionary")
		}
		plain = plain[used:]
		p.numbers = make([]uint64, count)
		for i := range p.numbers {
			p.numbers[i] = little.Uint64(plain)
			if p.numbers[i] < 1e9 {
				return packedBlock{}, corrupt("invalid packed number")
			}
			plain = plain[8:]
		}
	}
	if len(plain) > 24<<10 {
		return packedBlock{}, corrupt("packed template bytes exceed limit")
	}
	budget := 24 << 10
	for len(plain) > 0 {
		group := len(p.templates)
		if version >= groupedPackedVersion {
			parent, n := binary.Uvarint(plain)
			if n <= 0 || parent == 0 || parent > uint64(group) {
				return packedBlock{}, corrupt("invalid packed lane group")
			}
			group, plain = int(parent), plain[n:]
		}
		if len(p.templates) > 512 {
			return packedBlock{}, corrupt("invalid packed template count")
		}
		var prefix string
		if version == archivePackedVersion {
			parent, used := binary.Uvarint(plain)
			if used <= 0 || parent >= uint64(len(p.templates)) {
				return packedBlock{}, corrupt("invalid archive template reference")
			}
			plain = plain[used:]
			if parent != 0 {
				shared, used := binary.Uvarint(plain)
				if used <= 0 || shared == 0 || shared > uint64(len(p.templates[parent].text)) {
					return packedBlock{}, corrupt("invalid archive template prefix")
				}
				prefix, plain = p.templates[parent].text[:shared], plain[used:]
			}
		}
		tail, rest, ok := packedTake(plain)
		if !ok || len(prefix)+len(tail) > budget {
			return packedBlock{}, corrupt("invalid packed template length")
		}
		shape := prefix + string(tail)
		budget -= len(shape)
		plain = rest
		slots := 0
		for remaining := shape; ; slots++ {
			at := strings.IndexByte(remaining, 0xff)
			if at < 0 {
				if !utf8.ValidString(remaining) {
					return packedBlock{}, corrupt("invalid packed template text")
				}
				break
			}
			if slots == packedSlotLimit || at+1 >= len(remaining) || !utf8.ValidString(remaining[:at]) {
				return packedBlock{}, corrupt("invalid packed template marker")
			}
			code := remaining[at+1]
			if p.typed {
				if !typedSlotCode(code) {
					return packedBlock{}, corrupt("invalid typed slot")
				}
			} else {
				width := code &^ packedLargeSlot
				if width != 0 && (width&1 == 0 || width>>1 < 2 || width>>1 > 20) {
					return packedBlock{}, corrupt("invalid packed template width")
				}
			}
			remaining = remaining[at+2:]
		}
		if group != len(p.templates) {
			parent := p.templates[group]
			if parent.group != group || !sameLaneTypes(shape, slots, parent) {
				return packedBlock{}, corrupt("incompatible packed lane group")
			}
		}
		p.templates = append(p.templates, packedShape{shape, slots, group})
	}
	return p, nil
}

func (s *dictionaryScratch) inflatePacked(src, dst []byte, size int) ([]byte, error) {
	if s.packed == nil {
		var err error
		s.packed, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(packedWindow),
			zstd.WithDecoderMaxMemory(packedWindow), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return nil, err
		}
	}
	out, err := s.packed.DecodeAll(src, dst[:0])
	if err != nil || len(out) != size {
		return nil, corrupt("invalid packed zstd frame")
	}
	return out, nil
}

type packedCursor struct {
	packedBlock
	offset     int64
	plain      []byte
	meta       [4][]byte
	starts     [513]uint16
	lanes      []packedColumn
	typedLanes []typedPackedColumn
	rows       int
	sec, ns    int64
	ordinal    uint64
	line       []byte
}

type packedColumn struct {
	bytes []byte
	last  uint64
}

func (c *packedCursor) load(end int64, read func([]byte, int64) error, scratch *dictionaryScratch) error {
	var header [6]byte
	if end-c.offset < int64(len(header)) {
		return corrupt("truncated packed restart")
	}
	if err := read(header[:], c.offset); err != nil {
		return err
	}
	encoded, size, count := int(little.Uint16(header[:2])), int(little.Uint16(header[2:4])), int(little.Uint16(header[4:]))
	at := c.offset + int64(len(header))
	if encoded == 0 || encoded > size || size > packedRestartLimit || count == 0 || count > 2048 || size < count*4 ||
		int64(encoded) > end-at {
		return corrupt("invalid packed restart sizes")
	}
	if cap(c.plain) < size {
		c.plain = make([]byte, size)
	}
	c.plain = c.plain[:size]
	if encoded == size {
		if err := read(c.plain, at); err != nil {
			return err
		}
	} else {
		if cap(scratch.encoded) < encoded {
			scratch.encoded = make([]byte, packedWindow)
		}
		if err := read(scratch.encoded[:encoded], at); err != nil {
			return err
		}
		data, err := scratch.inflatePacked(scratch.encoded[:encoded], c.plain, size)
		if err != nil {
			return err
		}
		c.plain = data
	}
	c.offset, c.rows = at+int64(encoded), count
	c.sec, c.ns, c.ordinal = 0, 0, 0
	clear(c.starts[:])
	clear(c.lanes)
	c.lanes = c.lanes[:0]
	clear(c.typedLanes)
	c.typedLanes = c.typedLanes[:0]
	metaCount := 1
	if c.grouped {
		metaCount = len(c.meta)
	}
	rest := c.plain
	for i := range c.meta[:metaCount] {
		meta, tail, ok := packedTake(rest)
		if !ok {
			return corrupt("invalid packed metadata lane")
		}
		c.meta[i], rest = meta, tail
	}
	groups, n := binary.Uvarint(rest)
	if n <= 0 || groups > packedLaneLimit {
		return corrupt("invalid packed column count")
	}
	rest = rest[n:]
	for i := uint64(0); i < groups; i++ {
		id, n := binary.Uvarint(rest)
		if n <= 0 || id >= uint64(len(c.templates)) || c.starts[id] != 0 || c.templates[id].group != int(id) {
			return corrupt("invalid packed column template")
		}
		rest = rest[n:]
		slots := c.templates[id].slots
		if slots == 0 || len(c.lanes)+slots > packedLaneLimit {
			return corrupt("invalid packed lane count")
		}
		c.starts[id] = uint16(len(c.lanes) + 1)
		shape := c.templates[id].text
		for j := 0; j < slots; j++ {
			lane, tail, ok := packedTake(rest)
			if !ok || len(lane) == 0 {
				return corrupt("invalid packed lane data")
			}
			rest = tail
			if c.typed {
				var col typedPackedColumn
				if id != 0 {
					at := strings.IndexByte(shape, 0xff)
					code := shape[at+1]
					shape = shape[at+2:]
					var ok bool
					col, ok = unpackColumnVersion(lane, j, code, c.grouped)
					if !ok {
						return corrupt("invalid typed column")
					}
					lane = nil
				}
				c.typedLanes = append(c.typedLanes, col)
			}
			c.lanes = append(c.lanes, packedColumn{bytes: lane})
		}
	}
	if len(rest) != 0 {
		return corrupt("trailing packed restart data")
	}
	return nil
}

func packedTake(src []byte) (data, rest []byte, ok bool) {
	size, n := binary.Uvarint(src)
	if n <= 0 || size > uint64(len(src)-n) {
		return nil, nil, false
	}
	end := n + int(size)
	return src[n:end], src[end:], true
}

func (c *packedCursor) record(dst []byte) (Position, []byte, error) {
	var meta [4]uint64
	for i := range meta {
		lane := 0
		if c.grouped {
			lane = i
		}
		p := c.meta[lane]
		v, n := binary.Uvarint(p)
		if n <= 0 {
			return Position{}, nil, corrupt("invalid packed metadata")
		}
		meta[i], c.meta[lane] = v, p[n:]
	}
	ds, dn, delta, id := packedSigned(meta[0]), packedSigned(meta[1]), packedSigned(meta[2]), meta[3]
	if ds < minTime.Unix()-maxTime.Unix() || ds > maxTime.Unix()-minTime.Unix() ||
		dn <= -1e9 || dn >= 1e9 || id >= uint64(len(c.templates)) {
		return Position{}, nil, corrupt("invalid packed metadata value")
	}
	line := dst[:0]
	base := int(c.starts[c.templates[id].group]) - 1
	if id == 0 {
		if base < 0 {
			return Position{}, nil, corrupt("missing packed literal lane")
		}
		lane := &c.lanes[base]
		data, rest, ok := packedTake(lane.bytes)
		if !ok {
			return Position{}, nil, corrupt("invalid packed literal")
		}
		line = append(line, data...)
		lane.bytes = rest
	} else {
		t := c.templates[id]
		if t.slots != 0 && base < 0 {
			return Position{}, nil, corrupt("missing packed values")
		}
		shape := t.text
		var values [packedSlotLimit]uint64
		for i := 0; ; i++ {
			at := strings.IndexByte(shape, 0xff)
			if at < 0 {
				line = append(line, shape...)
				break
			}
			line = append(line, shape[:at]...)
			flags := shape[at+1]
			shape = shape[at+2:]
			if c.typed {
				var ok bool
				line, values[i], ok = c.typedLanes[base+i].appendValue(line, flags, values[:i])
				if !ok {
					return Position{}, nil, corrupt("invalid typed value")
				}
				continue
			}
			width := int((flags &^ packedLargeSlot) >> 1)
			lane := &c.lanes[base+i]
			delta, n := binary.Varint(lane.bytes)
			if n <= 0 {
				return Position{}, nil, corrupt("invalid packed decimal delta")
			}
			v := lane.last + uint64(delta)
			lane.bytes, lane.last = lane.bytes[n:], v
			if flags&packedLargeSlot != 0 {
				switch {
				case v == 0:
					v, n = binary.Uvarint(lane.bytes)
					if n <= 0 || v < 1e9 {
						return Position{}, nil, corrupt("invalid escaped packed decimal")
					}
					lane.bytes = lane.bytes[n:]
				case v <= uint64(len(c.numbers)):
					v = c.numbers[v-1]
				default:
					return Position{}, nil, corrupt("invalid packed decimal reference")
				}
			} else if v >= 1e9 {
				return Position{}, nil, corrupt("packed decimal exceeds limit")
			}
			var digits [20]byte
			text := strconv.AppendUint(digits[:0], v, 10)
			if width != 0 && len(text) >= width {
				return Position{}, nil, corrupt("invalid packed decimal width")
			}
			for i := len(text); i < width; i++ {
				line = append(line, '0')
			}
			line = append(line, text...)
		}
	}
	c.sec, c.ns, c.ordinal = c.sec+ds, c.ns+dn, c.ordinal+uint64(delta)
	if c.sec < minTime.Unix() || c.sec > maxTime.Unix() || c.ns < 0 || c.ns >= 1e9 {
		return Position{}, nil, corrupt("packed timestamp out of range")
	}
	t := time.Unix(c.sec, c.ns).UTC()
	c.rows--
	if !t.Before(maxTime) || (c.rows == 0) != (len(c.meta[0]) == 0) {
		return Position{}, nil, corrupt("invalid packed timestamp or row count")
	}
	if c.rows == 0 {
		for _, lane := range c.meta[1:] {
			if len(lane) != 0 {
				return Position{}, nil, corrupt("trailing packed metadata")
			}
		}
		for _, lane := range c.typedLanes {
			if lane.needsRow || !lane.data.exhausted() || !lane.cases.exhausted() || !lane.repeats.exhausted() {
				return Position{}, nil, corrupt("trailing typed column values")
			}
		}
		for _, lane := range c.lanes {
			if len(lane.bytes) != 0 {
				return Position{}, nil, corrupt("trailing packed column values")
			}
		}
	}
	return Position{t, c.ordinal}, line, nil
}

func sameLaneTypes(shape string, slots int, parent packedShape) bool {
	if slots != parent.slots {
		return false
	}
	other := parent.text
	for range slots {
		i, j := strings.IndexByte(shape, 0xff), strings.IndexByte(other, 0xff)
		a, b := shape[i+1], other[j+1]
		if a != b && (a > 20 || b > 20) {
			return false
		}
		shape, other = shape[i+2:], other[j+2:]
	}
	return true
}

func packedSigned(n uint64) int64 { return int64(n>>1) ^ -int64(n&1) }
