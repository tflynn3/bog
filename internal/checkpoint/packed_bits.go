package checkpoint

import (
	"encoding/binary"
	"math/bits"
)

// A field column is a predictor and a bit width, followed by a frame of
// reference and tightly packed residuals. The previous-value predictor also
// carries its initial value. A hex column may end in a second mask stream.
const (
	typedPrevious = 1
	typedXOR      = 2
	typedSubtract = typedXOR + packedSlots
	typedXORHigh  = typedSubtract + packedSlots
	typedXORLow   = typedXORHigh + packedSlots
	typedModeEnd  = typedXORLow + packedSlots
	typedCase     = 128
)

// Stream offsets are relative to the cursor's bounded restart buffer.
type typedBits struct {
	at, end uint16
	used    uint8
}

func (p *typedBits) take(data []byte, width int) (uint64, bool) {
	if width > int(p.end-p.at)*8-int(p.used) {
		return 0, false
	}
	var value uint64
	for written := 0; written < width; {
		n := min(8-int(p.used), width-written)
		value |= uint64(data[p.at]>>p.used&byte(1<<n-1)) << written
		written += n
		p.used += uint8(n)
		if p.used == 8 {
			p.at++
			p.used = 0
		}
	}
	return value, true
}

func (p typedBits) done(data []byte) bool {
	return p.at == p.end || p.end-p.at == 1 && p.used != 0 && data[p.at]>>p.used == 0
}

func writeTypedBits(dst []byte, width, at int, value uint64) {
	for width > 0 {
		n := min(8-at%8, width)
		dst[at/8] |= byte(value&uint64(1<<n-1)) << (at % 8)
		at += n
		width -= n
		value >>= n
	}
}

type typedReadLane struct {
	base, last    uint64
	bits, cases   typedBits
	width, mode   uint8
	first, unread bool
}

func (l *typedReadLane) open(data []byte, offset, slot int, code byte) bool {
	if len(data) < 3 {
		return false
	}
	mode, width := data[0], data[1]&^typedCase
	if width > 64 || mode >= typedXOR && (mode >= typedModeEnd || int(mode-typedXOR)%packedSlots >= slot) {
		return false
	}
	withCase := data[1]&typedCase != 0
	end := offset + len(data)
	data = data[2:]
	base, n := binary.Uvarint(data)
	if n <= 0 {
		return false
	}
	*l = typedReadLane{mode: mode, base: base, width: width, unread: true}
	data = data[n:]
	if mode == typedPrevious {
		seed, n := binary.Uvarint(data)
		if n <= 0 {
			return false
		}
		l.last, l.first = seed, true
		data = data[n:]
	}
	if withCase {
		if code < typedHex {
			return false
		}
		values, tail, ok := takePackedBytes(data)
		if !ok || len(tail) == 0 {
			return false
		}
		l.cases = typedBits{at: uint16(end - len(tail)), end: uint16(end)}
		end -= len(tail)
		data = values
	}
	l.bits = typedBits{at: uint16(end - len(data)), end: uint16(end)}
	return true
}

func (l *typedReadLane) next(data []byte, code byte, fields []PackedField) (PackedField, int, bool) {
	var v uint64
	l.unread = false
	if l.first {
		l.first = false
		v = l.last
	} else {
		x, ok := l.bits.take(data, int(l.width))
		if !ok || x > ^uint64(0)-l.base {
			return PackedField{}, 0, false
		}
		v = x + l.base
		switch {
		case l.mode == typedPrevious:
			v = l.last + uint64(unzigzag(v))
			l.last = v
		case l.mode >= typedXORLow:
			v ^= uint64(uint32(fields[l.mode-typedXORLow].Value))
		case l.mode >= typedXORHigh:
			v ^= fields[l.mode-typedXORHigh].Value >> 32
		case l.mode >= typedSubtract:
			v += fields[l.mode-typedSubtract].Value
		case l.mode >= typedXOR:
			v ^= fields[l.mode-typedXOR].Value
		}
	}
	var upper uint64
	if l.cases.end != 0 {
		var ok bool
		upper, ok = l.cases.take(data, int(code-typedHex)+1)
		if !ok {
			return PackedField{}, 0, false
		}
	}
	return typedField(code, v, uint16(upper))
}

func zigzag(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }

func unzigzag(v uint64) int64 { return int64(v>>1) ^ -int64(v&1) }

type typedPrediction struct {
	min, max uint64
	count    int
}

func (p *typedPrediction) add(v uint64) {
	if p.count == 0 {
		p.min, p.max = v, v
	} else {
		p.min, p.max = min(p.min, v), max(p.max, v)
	}
	p.count++
}

func (p typedPrediction) width() int { return bits.Len64(p.max - p.min) }

func (p typedPrediction) size() int { return typedByteCount(p.count, p.width()) + uvarintBytes(p.min) }

func typedByteCount(count, width int) int { return (count*width + 7) / 8 }

func uvarintBytes(v uint64) int { return (bits.Len64(v|1) + 6) / 7 }
