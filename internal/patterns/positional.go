package patterns

import (
	"crypto/sha256"
	"encoding/binary"
	"iter"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxPositionalSlots = 2

type wordShape struct {
	id    patternID
	spans [maxPositionalSlots]tokenSpan
}

type wordHint struct {
	shape patternID
	exact patternID
	spans [maxPositionalSlots]tokenSpan
}

type tokenSpan struct {
	start, end uint8 // Half-open token bounds.
}

// wordShapes masks one or two positional spans, keeping at least two literal
// word anchors. Each start has at most one end. Shared suffix digests let us
// stream the bounded set of masks.
func wordShapes(tokens []token, slots int) iter.Seq[wordShape] {
	return func(yield func(wordShape) bool) {
		var ends [maxTokens]uint8
		anchors := 0
		for i, t := range tokens {
			if !t.capture && (i+1 == len(tokens) || tokens[i+1].text != "=") && positionalWord(t.text) {
				anchors++
				ends[i] = uint8(positionalEnd(tokens, i))
			}
		}
		if anchors < slots+2 {
			return
		}

		var suffix [maxTokens + 1][sha256.Size]byte
		var scratch [sha256.Size + 1 + maxLine]byte
		for i := len(tokens) - 1; i >= 0; i-- {
			suffix[i] = extendShape(suffix[i+1], tokens[i], &scratch)
		}
		var prefix [sha256.Size]byte
		var mask [1 + 2*sha256.Size]byte
		mask[0] = byte(1 + slots) // Complete shape IDs start with a literal or capture marker.
		shape := func(before [sha256.Size]byte, end uint8) patternID {
			copy(mask[1:], before[:])
			copy(mask[1+sha256.Size:], suffix[end][:])
			digest := sha256.Sum256(mask[:])
			return patternID(digest[:16])
		}
		for i, t := range tokens {
			if end := ends[i]; end != 0 {
				first := tokenSpan{uint8(i), end}
				if slots == 1 {
					if !yield(wordShape{id: shape(prefix, end), spans: [2]tokenSpan{first}}) {
						return
					}
				} else {
					copy(scratch[:], prefix[:])
					scratch[sha256.Size] = 2 // Distinguish the first masked span from a lexical capture.
					masked := sha256.Sum256(scratch[:sha256.Size+1])
					for j := int(end); j < len(tokens); j++ {
						if last := ends[j]; last != 0 && !yield(wordShape{
							id: shape(masked, last), spans: [2]tokenSpan{first, {uint8(j), last}},
						}) {
							return
						}
						masked = extendShape(masked, tokens[j], &scratch)
					}
				}
			}
			prefix = extendShape(prefix, t, &scratch)
		}
	}
}

// A qualified name may have an attached numeric port. The qualification and
// byte adjacency keep ordinary labels and separators in the literal shape.
func positionalEnd(tokens []token, i int) int {
	if i+2 >= len(tokens) || tokens[i+1].text != ":" {
		return i + 1
	}
	name, colon, port := tokens[i], tokens[i+1], tokens[i+2]
	if int(name.start)+len(name.text) == int(colon.start) && colon.start+1 == port.start &&
		len(port.text) <= 5 && digits(port.text) && strings.ContainsAny(name.text, ".@") {
		return i + 3
	}
	return i + 1
}

// A positional value may contain punctuation (for example an email address or
// hostname). Require a letter so punctuation tokens remain structural, and
// retain the two literal anchors required by wordShapes.
func positionalWord(s string) bool {
	if s == "" || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsLetter(r) {
			return true
		}
	}
	return false
}

func extendShape(previous [sha256.Size]byte, t token, scratch *[sha256.Size + 1 + maxLine]byte) [sha256.Size]byte {
	copy(scratch[:], previous[:])
	if t.capture {
		scratch[sha256.Size] = 1
		return sha256.Sum256(scratch[:sha256.Size+1])
	}
	scratch[sha256.Size] = 0
	n := copy(scratch[sha256.Size+1:], t.text)
	return sha256.Sum256(scratch[:sha256.Size+1+n])
}

func (m *Model) wordPattern(tokens []token) wordShape {
	for i, learned := range m.learnedWords {
		if !learned {
			continue
		}
		var found wordShape
		for shape := range wordShapes(tokens, i+1) {
			if m.patterns[shape.id] != nil {
				if found != (wordShape{}) {
					return wordShape{}
				}
				found = shape
			}
		}
		if found != (wordShape{}) {
			return found
		}
	}
	return wordShape{}
}

// alignedTokens collapses each masked span into its original bytes. The
// resulting token indexes are shared by every row with this masked shape.
func (s wordShape) alignedTokens(line string, tokens []token) []token {
	dst, src := 0, 0
	for _, span := range s.spans {
		if span.end == 0 {
			break
		}
		first, last := tokens[span.start], tokens[span.end-1]
		dst += copy(tokens[dst:], tokens[src:span.start])
		tokens[dst] = token{
			text: line[first.start : int(last.start)+len(last.text)], start: first.start, capture: true,
		}
		dst++
		src = int(span.end)
	}
	dst += copy(tokens[dst:], tokens[src:])
	return tokens[:dst]
}

func (b *builder) learnWords(id patternID, line string, tokens []token, slots int) bool {
	m := b.model
	hints := &m.wordHints[slots-1]
	var selected wordShape
	var original wordHint
	var seed *learnedPattern
	for shape := range wordShapes(tokens, slots) {
		index := binary.LittleEndian.Uint64(shape.id[:8]) % uint64(len(hints))
		hint := hints[index]
		hints[index] = wordHint{shape: shape.id, exact: id, spans: shape.spans}
		if hint.shape != shape.id || hint.exact == id {
			continue
		}
		p := m.patterns[hint.exact]
		if p == nil {
			p = m.candidates[hint.exact].pattern
		}
		if p != nil && len(p.fields)+slots <= maxFields {
			if seed != nil {
				return false
			}
			selected, original, seed = shape, hint, p
		}
	}
	if seed == nil {
		return false
	}

	p := seed.clone()
	// The seed fields use lexical indexes. Drop captures inside new spans
	// and shift later fields by the number of tokens each span replaces.
	kept := p.fields[:0]
	for _, f := range p.fields {
		word := int(f.slot / 3)
		shift := 0
		for _, span := range original.spans[:slots] {
			if word < int(span.start) {
				break
			}
			if word < int(span.end) {
				shift = -1
				break
			}
			shift += int(span.end-span.start) - 1
		}
		if shift >= 0 {
			f.slot -= uint16(3 * shift)
			kept = append(kept, f)
		}
	}
	p.fields = kept
	tokens = selected.alignedTokens(line, tokens)
	p.label = label(tokens)
	shift := 0
	for _, span := range selected.spans[:slots] {
		slot := uint16(3 * (int(span.start) - shift))
		shift += int(span.end-span.start) - 1
		index := 0
		for index < len(p.fields) && p.fields[index].slot < slot {
			index++
		}
		p.fields = slices.Insert(p.fields, index, learnedField{slot: slot, kind: String, varies: true})
	}
	p.observe(tokens)
	pos := slices.Index(m.catalogOrder[:], original.exact)
	if pos < 0 {
		m.removeCandidate(original.exact, m.candidates[original.exact])
		pos = m.nextPattern
		m.nextPattern = (pos + 1) % len(m.catalogOrder)
	}
	b.publishPattern(selected.id, p, pos)
	m.learnedWords[slots-1] = true
	return true
}
