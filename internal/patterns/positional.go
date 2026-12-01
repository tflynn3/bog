package patterns

import (
	"crypto/sha256"
	"encoding/binary"
	"iter"
	"slices"
	"unicode"
	"unicode/utf8"
)

const maxPositionalSlots = 2

type wordShape struct {
	id    patternID
	words [maxPositionalSlots]int
}

type wordHint struct {
	shape patternID
	exact patternID
}

// wordShapes masks one or two positional words while preserving at least
// two literal word anchors. Key names remain structural. The shared suffix
// digests let us stream the bounded set of masks without storing it.
func wordShapes(tokens []token, slots int) iter.Seq[wordShape] {
	return func(yield func(wordShape) bool) {
		var words [maxTokens]bool
		anchors := 0
		for i, t := range tokens {
			if !t.capture && (i+1 == len(tokens) || tokens[i+1].text != "=") && positionalWord(t.text) {
				anchors++
				words[i] = true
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
		shape := func(before [sha256.Size]byte, last int) patternID {
			copy(mask[1:], before[:])
			copy(mask[1+sha256.Size:], suffix[last+1][:])
			digest := sha256.Sum256(mask[:])
			return patternID(digest[:16])
		}
		for i, t := range tokens {
			if words[i] {
				if slots == 1 {
					if !yield(wordShape{id: shape(prefix, i), words: [2]int{i}}) {
						return
					}
				} else {
					copy(scratch[:], prefix[:])
					scratch[sha256.Size] = 2 // Distinguish the first masked word from a lexical capture.
					masked := sha256.Sum256(scratch[:sha256.Size+1])
					for j := i + 1; j < len(tokens); j++ {
						if words[j] && !yield(wordShape{id: shape(masked, j), words: [2]int{i, j}}) {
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

func (m *Model) wordPattern(tokens []token) patternID {
	for i, learned := range m.learnedWords {
		if !learned {
			continue
		}
		var found patternID
		for shape := range wordShapes(tokens, i+1) {
			if m.patterns[shape.id] != nil {
				if found != (patternID{}) {
					return patternID{}
				}
				found = shape.id
			}
		}
		if found != (patternID{}) {
			return found
		}
	}
	return patternID{}
}

func (b *builder) learnWords(id patternID, tokens []token, slots int) bool {
	m := b.model
	hints := &m.wordHints[slots-1]
	var selected wordShape
	var original patternID
	var seed *learnedPattern
	for shape := range wordShapes(tokens, slots) {
		index := binary.LittleEndian.Uint64(shape.id[:8]) % uint64(len(hints))
		hint := hints[index]
		hints[index] = wordHint{shape: shape.id, exact: id}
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
			selected, original, seed = shape, hint.exact, p
		}
	}
	if seed == nil {
		return false
	}

	p := seed.clone()
	words := selected.words[:slots]
	p.label = label(tokens, words)
	for _, word := range words {
		slot := uint16(3 * word)
		index := 0
		for index < len(p.fields) && p.fields[index].slot < slot {
			index++
		}
		p.fields = slices.Insert(p.fields, index, learnedField{slot: slot, kind: String, varies: true})
	}
	p.observe(tokens)
	pos := slices.Index(m.catalogOrder[:], original)
	if pos < 0 {
		m.removeCandidate(original, m.candidates[original])
		pos = m.nextPattern
		m.nextPattern = (pos + 1) % len(m.catalogOrder)
	}
	b.publishPattern(selected.id, p, pos)
	m.learnedWords[slots-1] = true
	return true
}
