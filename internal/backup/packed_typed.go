package backup

import (
	"encoding/binary"
	"math/bits"
	"strconv"
)

const (
	typedPackedVersion = 4
	typedIPCode        = 32
	typedHexCode       = 64
	sparseColumn       = 130
	repeatedColumn     = sparseColumn + packedSlotLimit + 1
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
	data, cases, repeats  packedBitStream
	base, seed, previous  uint64
	width, mode           int
	needsRow, initialSeed bool
}

func unpackColumn(src []byte, slot int, code byte) (typedPackedColumn, bool) {
	return unpackColumnVersion(src, slot, code, false)
}

func unpackColumnVersion(src []byte, slot int, code byte, grouped bool) (typedPackedColumn, bool) {
	var c typedPackedColumn
	if len(src) < 3 {
		return c, false
	}
	c.mode, c.width = int(src[0]), int(src[1]&127)
	if c.width > 64 {
		return c, false
	}
	sparse := c.mode
	if sparse >= repeatedColumn {
		sparse -= repeatedColumn - sparseColumn
	}
	if c.mode >= sparseColumn {
		if !grouped || sparse-sparseColumn > slot || (sparse == sparseColumn) != (c.width == 0) {
			return c, false
		}
	} else if c.mode >= 2 && (c.mode-2)%32 >= slot {
		return c, false
	}
	caseMask := src[1]&128 != 0
	v, n := binary.Uvarint(src[2:])
	if n <= 0 {
		return c, false
	}
	src = src[2+n:]
	c.base = v
	if c.mode >= sparseColumn {
		c.seed, n = binary.Uvarint(src)
		if n <= 0 || c.seed&c.base != 0 || bits.OnesCount64(c.seed&^(c.seed<<1)) > 8 ||
			sparse != sparseColumn && (c.seed|c.base)>>c.width != 0 {
			return c, false
		}
		src = src[n:]
		if c.mode >= repeatedColumn {
			data, rest, ok := packedTake(src)
			if !ok || len(data) == 0 {
				return c, false
			}
			c.repeats.data, src = data, rest
		}
	} else if c.mode == 1 {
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
	if c.mode >= sparseColumn {
		mode := c.mode
		var repeat uint64
		if mode >= repeatedColumn {
			mode -= repeatedColumn - sparseColumn
			var ok bool
			repeat, ok = c.repeats.read(1)
			if !ok || repeat != 0 && c.needsRow {
				return nil, 0, false
			}
		}
		if repeat != 0 {
			v = c.previous
		} else {
			x, ok := c.data.read(bits.OnesCount64(c.seed))
			if !ok {
				return nil, 0, false
			}
			v = c.base
			for mask := c.seed; mask != 0; {
				at := bits.TrailingZeros64(mask)
				n := bits.TrailingZeros64(^(mask >> at))
				run := uint64(1)<<n - 1
				v |= (x & run) << at
				x >>= n
				mask &^= run << at
			}
			if mode != sparseColumn {
				v ^= values[mode-sparseColumn-1] & (1<<c.width - 1)
			}
		}
		c.previous = v
	} else if c.initialSeed {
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
	c.needsRow = false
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
