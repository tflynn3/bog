package backup

import (
	"encoding/binary"
	"strconv"
)

const (
	typedPackedVersion = 4
	typedIPCode        = 32
	typedHexCode       = 64
)

func typedSlotCode(code byte) bool {
	return code == 0 || code >= 2 && code <= 20 || code == typedIPCode || code >= typedHexCode && code < typedHexCode+16
}

type packedBitStream struct {
	data []byte
	at   int
}

func (s *packedBitStream) read(width int) (uint64, bool) {
	if width > len(s.data)*8-s.at {
		return 0, false
	}
	if width == 0 {
		return 0, true
	}
	// A 64-bit value starting inside a byte can overlap nine bytes.
	start := s.at / 8
	end := (s.at + width + 7) / 8
	var buf [8]byte
	copy(buf[:], s.data[start:end])
	shift := s.at % 8
	value := little.Uint64(buf[:]) >> shift
	if end-start > len(buf) {
		value |= uint64(s.data[start+len(buf)]) << (64 - shift)
	}
	s.at += width
	return value & (1<<width - 1), true
}

func (s packedBitStream) exhausted() bool {
	return len(s.data) == (s.at+7)/8 &&
		(s.at%8 == 0 || s.data[s.at/8]>>(s.at%8) == 0)
}

type typedPackedColumn struct {
	data, cases           packedBitStream
	base, seed            uint64
	width, mode           int
	needsRow, initialSeed bool
}

func unpackColumn(src []byte, slot int, code byte) (typedPackedColumn, bool) {
	var c typedPackedColumn
	if len(src) < 3 {
		return c, false
	}
	c.mode, c.width = int(src[0]), int(src[1]&127)
	if c.width > 64 || c.mode >= 2 && (c.mode >= 130 || (c.mode-2)%32 >= slot) {
		return c, false
	}
	caseMask := src[1]&128 != 0
	v, n := binary.Uvarint(src[2:])
	if n <= 0 {
		return c, false
	}
	src = src[2+n:]
	c.base = v
	if c.mode == 1 {
		c.seed, n = binary.Uvarint(src)
		if n <= 0 {
			return c, false
		}
		src = src[n:]
		c.initialSeed = true
	}
	if caseMask {
		if code < typedHexCode {
			return c, false
		}
		data, cases, ok := packedTake(src)
		if !ok || len(cases) == 0 {
			return c, false
		}
		src, c.cases.data = data, cases
	}
	c.data.data, c.needsRow = src, true
	return c, true
}

func (c *typedPackedColumn) appendValue(line []byte, code byte, values []uint64) ([]byte, uint64, bool) {
	var v uint64
	c.needsRow = false
	if c.initialSeed {
		v = c.seed
		c.initialSeed = false
	} else {
		x, ok := c.data.read(c.width)
		if !ok || x > ^uint64(0)-c.base {
			return nil, 0, false
		}
		v = x + c.base
		switch {
		case c.mode == 1:
			delta := (v >> 1) ^ (0 - (v & 1))
			v = c.seed + delta
			c.seed = v
		case c.mode >= 98:
			v ^= uint64(uint32(values[c.mode-98]))
		case c.mode >= 66:
			v ^= values[c.mode-66] >> 32
		case c.mode >= 34:
			v += values[c.mode-34]
		case c.mode >= 2:
			v ^= values[c.mode-2]
		}
	}
	switch {
	case code == typedIPCode:
		if v > 0xffffffff {
			return nil, 0, false
		}
		for i := 3; i >= 0; i-- {
			if i != 3 {
				line = append(line, '.')
			}
			line = strconv.AppendUint(line, v>>(8*i)&255, 10)
		}
	case code >= typedHexCode:
		width := int(code-typedHexCode) + 1
		var uppercase uint64
		if c.cases.data != nil {
			var ok bool
			uppercase, ok = c.cases.read(width)
			if !ok {
				return nil, 0, false
			}
		}
		if v>>(width*4) != 0 {
			return nil, 0, false
		}
		for i := width - 1; i >= 0; i-- {
			digit := v >> (i * 4) & 15
			if uppercase>>i&1 != 0 {
				if digit < 10 {
					return nil, 0, false
				}
				line = append(line, "0123456789ABCDEF"[digit])
			} else {
				line = append(line, "0123456789abcdef"[digit])
			}
		}
	default:
		var buf [20]byte
		digits := strconv.AppendUint(buf[:0], v, 10)
		if code != 0 && len(digits) >= int(code) {
			return nil, 0, false
		}
		for i := len(digits); i < int(code); i++ {
			line = append(line, '0')
		}
		line = append(line, digits...)
	}
	return line, v, true
}
