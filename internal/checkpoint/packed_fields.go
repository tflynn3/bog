package checkpoint

import (
	"math/bits"
	"strconv"
	"strings"
	"unicode/utf8"
)

// PackedKind describes how a typed template slot renders its value.
type PackedKind uint8

const (
	PackedDecimal PackedKind = iota + 1
	PackedIPv4
	PackedHex
)

const (
	typedBlockVersion   = 4
	groupedBlockVersion = 5
	typedIPv4           = 32
	typedHex            = 64 // Plus the number of digits minus one.
)

// PackedField is a copy of a current slot. IPv4 Value is in network byte order.
// Width is the minimum decimal width (zero for unpadded decimal), zero for
// IPv4, or the exact hexadecimal width. Uppercase uses one bit per hex digit
// starting from the rightmost digit.
type PackedField struct {
	Kind      PackedKind
	Value     uint64
	Width     uint8
	Uppercase uint16
}

// AppendText appends the exact spelling of a field returned by Slot.
func (f PackedField) AppendText(dst []byte) []byte {
	switch f.Kind {
	case PackedDecimal:
		var digits [20]byte
		text := strconv.AppendUint(digits[:0], f.Value, 10)
		for i := len(text); i < int(f.Width); i++ {
			dst = append(dst, '0')
		}
		return append(dst, text...)
	case PackedIPv4:
		dst = strconv.AppendUint(dst, f.Value>>24, 10)
		for shift := 16; shift >= 0; shift -= 8 {
			dst = append(dst, '.')
			dst = strconv.AppendUint(dst, f.Value>>shift&255, 10)
		}
		return dst
	case PackedHex:
		for i := int(f.Width) - 1; i >= 0; i-- {
			const lower = "0123456789abcdef"
			b := lower[f.Value>>(4*i)&15]
			if f.Uppercase>>i&1 != 0 {
				b -= 'a' - 'A'
			}
			dst = append(dst, b)
		}
	}
	return dst
}

func typedField(code byte, v uint64, upper uint16) (PackedField, int, bool) {
	switch {
	case code == 0 || code >= 2 && code <= 20:
		digits := decimalDigits(v)
		return PackedField{Kind: PackedDecimal, Value: v, Width: code}, max(int(code), digits), code == 0 || digits < int(code)
	case code == typedIPv4:
		n := 3
		for shift := 0; shift < 32; shift += 8 {
			n += decimalDigits(v >> shift & 255)
		}
		return PackedField{Kind: PackedIPv4, Value: v}, n, v <= 0xffffffff
	case code >= typedHex && code < typedHex+16:
		width := code - typedHex + 1
		f := PackedField{Kind: PackedHex, Value: v, Width: width, Uppercase: upper}
		if v>>(4*width) != 0 || uint32(upper)>>width != 0 {
			return PackedField{}, 0, false
		}
		for mask := upper; mask != 0; mask &= mask - 1 {
			if v>>(4*bits.TrailingZeros16(mask))&15 < 10 {
				return PackedField{}, 0, false
			}
		}
		return f, int(width), true
	default:
		return PackedField{}, 0, false
	}
}

func validTypedSlot(code byte) bool {
	return code == 0 || code >= 2 && code <= 20 || code == typedIPv4 || code >= typedHex && code < typedHex+16
}

// PackedFields is a read-only view of a typed row's template and typed values.
// The view is valid until the next call to Next on its cursor.
type PackedFields struct {
	template *packedTemplate
	fields   *[packedSlots]PackedField
}

// PackedFields returns a view for the current typed templated row. Literal rows
// and v1 through v3 blocks do not expose a view.
func (c *BlockCursor) PackedFields() (PackedFields, bool) {
	if !c.hasRecord || c.reader.version < typedBlockVersion || c.packedID == 0 {
		return PackedFields{}, false
	}
	return PackedFields{&c.reader.templates[c.packedID], &c.typedFields}, true
}

func (p PackedFields) SlotCount() int {
	if p.template == nil {
		return 0
	}
	return len(p.template.slots)
}

// Slot returns the typed value between Literal(i) and Literal(i+1).
func (p PackedFields) Slot(i int) (PackedField, bool) {
	if i < 0 || i >= p.SlotCount() {
		return PackedField{}, false
	}
	return p.fields[i], true
}

// Literal returns a template fragment, including empty fragments at boundaries
// or between adjacent slots. A template with n slots has n+1 fragments.
func (p PackedFields) Literal(i int) (string, bool) {
	if p.template == nil || i < 0 || i > p.SlotCount() {
		return "", false
	}
	start, end := 0, len(p.template.shape)
	if i > 0 {
		start = int(p.template.slots[i-1]) + 2
	}
	if i < p.SlotCount() {
		end = int(p.template.slots[i])
	}
	return p.template.shape[start:end], true
}

func (c *BlockCursor) readTypedLine(dst []byte) {
	p, _ := c.PackedFields()
	line := dst[:0]
	for i, field := range p.fields[:p.SlotCount()] {
		part, _ := p.Literal(i)
		line = field.AppendText(append(line, part...))
	}
	last, _ := p.Literal(p.SlotCount())
	copy(dst[len(line):], last)
}

func parsePackedTemplate(shape string, typed bool) (packedTemplate, bool) {
	t := packedTemplate{shape: shape, size: len(shape)}
	for offset := 0; ; {
		part := shape[offset:]
		i := strings.IndexByte(part, packedMarker)
		if i < 0 {
			return t, utf8.ValidString(part)
		}
		if i+1 == len(part) || len(t.slots) == packedSlots || !utf8.ValidString(part[:i]) {
			return packedTemplate{}, false
		}
		code := part[i+1]
		if typed {
			if !validTypedSlot(code) {
				return packedTemplate{}, false
			}
		} else {
			w := code &^ packedLongFlag
			if w != 0 && (w&1 == 0 || w>>1 < 2 || w>>1 > 20) {
				return packedTemplate{}, false
			}
		}
		t.slots = append(t.slots, uint16(offset+i))
		t.size -= 2
		offset += i + 2
	}
}

func compatiblePackedSlots(a, b *packedTemplate) bool {
	if len(a.slots) != len(b.slots) {
		return false
	}
	for i, at := range a.slots {
		x, y := a.shape[at+1], b.shape[b.slots[i]+1]
		if x != y && (x > 20 || y > 20) {
			return false
		}
	}
	return true
}
