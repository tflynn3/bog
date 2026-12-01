package patterns

import (
	"encoding/binary"
	"strings"
	"unicode"

	"bog/internal/store"
)

// PackedEquality returns the comparison for an eligible whole-token field.
// Dotted components and other operations use the exact matcher.
func (p Predicate) PackedEquality() (kind Type, ip uint32, text string) {
	if p.gte || p.field%3 != 0 {
		return "", 0, ""
	}
	switch p.kind {
	case IPv4:
		addr := p.ip.As4()
		return IPv4, binary.BigEndian.Uint32(addr[:]), ""
	case String:
		return String, 0, p.text
	default:
		return "", 0, ""
	}
}

// PackedPart is an immutable literal followed by a representative of one
// encoded lane. Representatives contain only ASCII digits, dots, or hex
// letters. They preserve dot count, the leading digit class, and whether
// the lane consists entirely of digits or letters. The last part has no lane.
type PackedPart struct {
	Literal, Representative string
}

// PackedBinding names the lanes and the leading and trailing literal text of
// a complete learned token. First and End delimit a half-open lane interval.
// A literal token has an empty interval and keeps its text in Prefix.
type PackedBinding struct {
	First, End     int
	Prefix, Suffix string
	Valid          bool
}

const maxPackedLanes = 32

// PackedBindingScratchBytes bounds temporary binding storage and the one
// request-local template alongside the normal exact matcher reservation.
const PackedBindingScratchBytes = 48 << 10

// BindPacked binds a whole lexical token to the template using representative
// values. The representatives stand in for lane text during tokenization.
// Bind only when changes in the lane text preserve token positions. A valid
// binding can reject unequal values, and admitted rows still need Match.
func (m *Model) BindPacked(p Predicate, parts []PackedPart, work *store.QueryWork) (PackedBinding, error) {
	if kind, _, _ := p.PackedEquality(); kind == "" || len(parts) == 0 || len(parts) > maxPackedLanes+1 {
		return PackedBinding{}, nil
	}
	size := 0
	for _, part := range parts {
		if len(part.Literal) > maxLine-size || len(part.Representative) > maxLine-size-len(part.Literal) {
			return PackedBinding{}, nil
		}
		size += len(part.Literal) + len(part.Representative)
	}
	if err := work.Charge(1, 16*uint64(size)); err != nil {
		return PackedBinding{}, err
	}
	var probe strings.Builder
	probe.Grow(size)
	var lanes [maxPackedLanes]packedSpan
	for i, part := range parts {
		probe.WriteString(part.Literal)
		if i+1 < len(parts) {
			start := probe.Len()
			probe.WriteString(part.Representative)
			lanes[i] = packedSpan{start, probe.Len()}
		}
	}
	line := probe.String()
	spans := lanes[:len(parts)-1]
	if !packedTokenPositions(line, spans) {
		return PackedBinding{}, nil
	}
	var scratch [maxTokens]token
	tokens, ok := tokenize(line, &scratch)
	index := int(p.field / 3)
	if !ok || index >= len(tokens) {
		return PackedBinding{}, nil
	}
	id := shapeID(tokens)
	if m.patterns[id] == nil {
		if err := work.Charge(m.MatchWork(line)); err != nil {
			return PackedBinding{}, err
		}
		id = m.wordPattern(tokens)
	}
	if id != p.pattern {
		return PackedBinding{}, nil
	}

	// The ordinary lexer only skips whitespace here. Prefix, slash, and
	// punctuation splits consume contiguous pieces of the original word.
	rest := line
	for _, t := range tokens[:index] {
		rest = strings.TrimLeftFunc(rest, unicode.IsSpace)[len(t.text):]
	}
	rest = strings.TrimLeftFunc(rest, unicode.IsSpace)
	start := len(line) - len(rest)
	end := start + len(tokens[index].text)
	first, last := packedOverlaps(spans, start, end)
	if first == last {
		return PackedBinding{Prefix: line[start:end], Valid: true}, nil
	}
	if spans[first].start < start || spans[last-1].end > end {
		return PackedBinding{}, nil
	}
	return PackedBinding{
		First: first, End: last, Prefix: line[start:spans[first].start], Suffix: line[spans[last-1].end:end], Valid: true,
	}, nil
}

type packedSpan struct{ start, end int }

func packedOverlaps(lanes []packedSpan, start, end int) (first, last int) {
	for first < len(lanes) && lanes[first].end <= start {
		first++
	}
	last = first
	for last < len(lanes) && lanes[last].start < end {
		last++
	}
	return first, last
}

func packedTokenPositions(line string, lanes []packedSpan) bool {
	// message recognizes two transport headers. Their date and clock checks
	// can depend on the original widths and their emitter check on equality.
	// Leave those layouts to the exact matcher. Use its space/tab boundaries.
	var words [3]string
	rest := line
	for i := range words {
		rest = strings.TrimLeft(rest, " \t")
		end := strings.IndexAny(rest, " \t")
		if end < 0 {
			end = len(rest)
		}
		words[i], rest = rest[:end], rest[end:]
	}
	if couldBePackedDate(words[0]) && strings.Count(words[1], ":") >= 2 || digits(words[1]) && couldBePackedDate(words[2]) {
		return false
	}

	// Packed lanes cannot introduce whitespace or structural punctuation.
	// Their digit and letter classes preserve the lexer's underscore split.
	// A slash split is stable if its address is literal or one IPv4 lane.
	rest = line
	for word := range strings.FieldsFuncSeq(line, func(r rune) bool {
		return unicode.IsSpace(r) || r < 128 && punctuation(byte(r))
	}) {
		at := strings.Index(rest, word)
		start := len(line) - len(rest) + at
		rest = rest[at+len(word):]
		slash := strings.LastIndexByte(word, '/')
		if slash < 0 || strings.Count(word[slash+1:], ".") != 3 {
			continue
		}
		suffix := start + slash + 1
		end := start + len(word)
		first, last := packedOverlaps(lanes, suffix, end)
		if first != last && (last != first+1 || lanes[first] != (packedSpan{suffix, end}) || !isIPv4(word[slash+1:])) {
			return false
		}
	}
	return true
}

func couldBePackedDate(word string) bool {
	// A representative can shorten a run of digits, but cannot change
	// whether a word contains a character forbidden in a calendar date.
	return word != "" && strings.IndexFunc(word, func(r rune) bool {
		return (r < '0' || r > '9') && r != '-' && r != '.' && r != '/'
	}) < 0
}
