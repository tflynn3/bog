package backup

import (
	"encoding/binary"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

// Independent reader for the v3 and v4 formats in checkpoint/BLOCK_FORMAT.md.
const (
	packedVersion      = 3
	packedPrefix       = blockHeader + 8
	packedWindow       = 64 << 10
	packedRestartLimit = 32 << 10
	packedLaneLimit    = 512
	packedLargeSlot    = 64
	packedSlotLimit    = 32
)

type packedBlock struct {
	templates []packedShape
	numbers   []uint64
	start     int64
	typed     bool
}

type packedShape struct {
	text  string
	slots int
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
	p := packedBlock{templates: []packedShape{{slots: 1}}, start: int64(start), typed: little.Uint32(b[:4]) == typedPackedVersion}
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
	for len(plain) > 0 {
		length, n := binary.Uvarint(plain)
		if n <= 0 || length > uint64(len(plain)-n) || len(p.templates) > 512 {
			return packedBlock{}, corrupt("invalid packed template length or count")
		}
		shape := string(plain[n : uint64(n)+length])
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
		p.templates = append(p.templates, packedShape{shape, slots})
		plain = plain[uint64(n)+length:]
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
	meta       []byte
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
	meta, rest, ok := packedTake(c.plain)
	if !ok {
		return corrupt("invalid packed metadata lane")
	}
	c.meta = meta
	groups, n := binary.Uvarint(rest)
	if n <= 0 || groups > packedLaneLimit {
		return corrupt("invalid packed column count")
	}
	rest = rest[n:]
	for i := uint64(0); i < groups; i++ {
		id, n := binary.Uvarint(rest)
		if n <= 0 || id >= uint64(len(c.templates)) || c.starts[id] != 0 {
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
					col, ok = unpackColumn(lane, j, code)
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
	p := c.meta
	ds, n := binary.Varint(p)
	if n <= 0 || ds < minTime.Unix()-maxTime.Unix() || ds > maxTime.Unix()-minTime.Unix() {
		return Position{}, nil, corrupt("invalid packed seconds delta")
	}
	p = p[n:]
	dn, n := binary.Varint(p)
	if n <= 0 || dn <= -1e9 || dn >= 1e9 {
		return Position{}, nil, corrupt("invalid packed nanoseconds delta")
	}
	p = p[n:]
	delta, n := binary.Varint(p)
	if n <= 0 {
		return Position{}, nil, corrupt("invalid packed ordinal delta")
	}
	p = p[n:]
	id, n := binary.Uvarint(p)
	if n <= 0 || id >= uint64(len(c.templates)) {
		return Position{}, nil, corrupt("invalid packed template reference")
	}
	p = p[n:]
	line := dst[:0]
	base := int(c.starts[id]) - 1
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
	c.meta, c.rows = p, c.rows-1
	if !t.Before(maxTime) || (c.rows == 0) != (len(p) == 0) {
		return Position{}, nil, corrupt("invalid packed timestamp or row count")
	}
	if c.rows == 0 {
		for _, lane := range c.typedLanes {
			if lane.needsRow || !lane.data.exhausted() || !lane.cases.exhausted() {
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
