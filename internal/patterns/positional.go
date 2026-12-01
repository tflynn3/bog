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

const (
	maxPositionalSlots  = 2
	maxPositionalTokens = 7 // A qualified word plus up to three separator/value pairs.
)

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
		for i := 0; i < len(tokens); {
			t := tokens[i]
			if i+1 < len(tokens) && tokens[i+1].text == "=" || !positionalWord(t.text) {
				i++
				continue
			}
			end := positionalEnd(tokens, i)
			if !t.capture || end > i+1 {
				ends[i] = uint8(end)
			}
			if !t.capture {
				anchors++
			}
			i = end
		}
		if anchors < 2 {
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
			if end := ends[i]; end != 0 && (t.capture || anchors > 2) {
				first := tokenSpan{uint8(i), end}
				if slots == 1 {
					if !yield(wordShape{id: shape(prefix, end), spans: [2]tokenSpan{first}}) {
						return
					}
				} else {
					copy(scratch[:], prefix[:])
					scratch[sha256.Size] = 2 // Distinguish the first masked span from a lexical capture.
					masked := sha256.Sum256(scratch[:sha256.Size+1])
					remaining := anchors
					if !t.capture {
						remaining--
					}
					for j := int(end); j < len(tokens); j++ {
						if last := ends[j]; last != 0 && (tokens[j].capture || remaining > 2) && !yield(wordShape{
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

// A qualified name can include attached components such as a port, realm or
// numeric suffix. Qualification keeps plain labels structural. Only interior
// separators between adjacent fragments can join a span.
func positionalEnd(tokens []token, i int) int {
	end := i + 1
	if end+1 >= len(tokens) || !strings.ContainsAny(tokens[i].text, ".@") {
		return end
	}
	for end+1 < len(tokens) {
		left, separator, right := tokens[end-1], tokens[end], tokens[end+1]
		switch separator.text {
		case ":", ",", ";":
		default:
			return end
		}
		if int(left.start)+len(left.text) != int(separator.start) || separator.start+1 != right.start ||
			end+2 < len(tokens) && tokens[end+2].text == "=" || !right.capture && !positionalWord(right.text) {
			return end
		}
		if end+2-i > maxPositionalTokens {
			return i + 1 // Keep an overlong value's full punctuation in the shape.
		}
		end += 2
	}
	return end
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
