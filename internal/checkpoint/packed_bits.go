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
	typedSparse   = typedModeEnd
	typedRepeat   = typedSparse + packedSlots + 1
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
	shift := int(p.used)
	if width >= 16 && width+shift <= 64 && p.end-p.at >= 8 {
		word := binary.LittleEndian.Uint64(data[p.at:])
		bits := width + shift
		p.at += uint16(bits / 8)
		p.used = uint8(bits % 8)
		return word >> shift & (uint64(1)<<width - 1), true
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
	offset, shift := at/8, at%8
	if width >= 16 && width+shift <= 64 && len(dst)-offset >= 8 {
		// Preserve neighboring bits in the same word. The final bytes
		// of a lane still use the bounded byte writer below.
		word := dst[offset:]
		v := (value & (uint64(1)<<width - 1)) << shift
		binary.LittleEndian.PutUint64(word, binary.LittleEndian.Uint64(word)|v)
		return
	}
	for width > 0 {
		n := min(8-at%8, width)
		dst[at/8] |= byte(value&uint64(1<<n-1)) << (at % 8)
		at += n
		width -= n
		value >>= n
	}
}

type typedReadLane struct {
	base, last, previous uint64
	bits, cases, repeats typedBits
	width, mode          uint8
	first, unread        bool
}

func (l *typedReadLane) open(data []byte, offset, slot int, code byte, grouped bool) bool {
	if len(data) < 3 {
		return false
	}
	mode, width := data[0], data[1]&^typedCase
	if width > 64 {
		return false
	}
	sparse := mode
	if sparse >= typedRepeat {
		sparse -= typedRepeat - typedSparse
	}
	switch {
	case mode >= typedSparse:
		if !grouped || int(sparse-typedSparse) > slot || (sparse == typedSparse) != (width == 0) {
			return false
		}
	case mode >= typedXOR:
		if int(mode-typedXOR)%packedSlots >= slot {
			return false
		}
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
	if mode >= typedSparse {
		mask, n := binary.Uvarint(data)
		if n <= 0 || mask&base != 0 || maskRuns(mask) > 8 ||
			sparse != typedSparse && (mask|base)>>width != 0 {
			return false
		}
		l.last = mask
		data = data[n:]
		if mode >= typedRepeat {
			rep, tail, ok := takePackedBytes(data)
			if !ok || len(rep) == 0 {
				return false
			}
			start := end - len(tail) - len(rep)
			l.repeats = typedBits{at: uint16(start), end: uint16(start + len(rep))}
			data = tail
		}
	} else if mode == typedPrevious {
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
	if l.mode >= typedSparse {
		mode := l.mode
		var repeat uint64
		if mode >= typedRepeat {
			mode -= typedRepeat - typedSparse
			var ok bool
			repeat, ok = l.repeats.take(data, 1)
			if !ok || repeat != 0 && l.unread {
				return PackedField{}, 0, false
			}
		}
		if repeat != 0 {
			v = l.previous
		} else {
			compact, ok := l.bits.take(data, bits.OnesCount64(l.last))
			if !ok {
				return PackedField{}, 0, false
			}
			v = l.base | spreadPackedBits(compact, l.last)
			if mode != typedSparse {
				v ^= fields[mode-typedSparse-1].Value & (1<<l.width - 1)
			}
		}
		l.previous = v
	} else if l.first {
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
	l.unread = false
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

func maskRuns(mask uint64) int { return bits.OnesCount64(mask &^ (mask << 1)) }

func gatherPackedBits(value, mask uint64) uint64 {
	var out uint64
	var shift int
	for mask != 0 {
		start := bits.TrailingZeros64(mask)
		width := bits.TrailingZeros64(^(mask >> start))
		run := uint64(1)<<width - 1
		out |= (value >> start & run) << shift
		mask &^= run << start
		shift += width
	}
	return out
}

func spreadPackedBits(value, mask uint64) uint64 {
	var out uint64
	for mask != 0 {
		start := bits.TrailingZeros64(mask)
		width := bits.TrailingZeros64(^(mask >> start))
		run := uint64(1)<<width - 1
		out |= (value & run) << start
		mask &^= run << start
		value >>= width
	}
	return out
}

type sparsePrediction struct {
	all, any uint64
}

func (p *sparsePrediction) add(v uint64) {
	p.all &= v
	p.any |= v
}
