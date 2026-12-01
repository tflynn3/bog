package patterns

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strings"
	"unicode"
)

type wordShape struct {
	id    patternID
	index int
}

type wordHint struct {
	shape patternID
	exact patternID
}

// wordShapes masks one positional word at a time while preserving at least
// two literal word anchors. Key names remain structural. Chaining the prefix
// and suffix digests keeps the work linear in the size of the tokenized line.
func wordShapes(tokens []token, dst *[maxTokens]wordShape) []wordShape {
	var words [maxTokens]bool
	anchors := 0
	for i, t := range tokens {
		if !t.capture && (i+1 == len(tokens) || tokens[i+1].text != "=") && strings.IndexFunc(t.text, notLetter) < 0 {
			anchors++
			words[i] = true
		}
	}
	if anchors < 3 {
		return nil
	}

	var suffix [maxTokens + 1][sha256.Size]byte
	var scratch [sha256.Size + 1 + maxLine]byte
	for i := len(tokens) - 1; i >= 0; i-- {
		suffix[i] = extendShape(suffix[i+1], tokens[i], &scratch)
	}
	var prefix [sha256.Size]byte
	var mask [1 + 2*sha256.Size]byte
	mask[0] = 2 // Complete shape IDs start with a literal or capture marker.
	out := dst[:0]
	for i, t := range tokens {
		if words[i] {
			copy(mask[1:], prefix[:])
			copy(mask[1+sha256.Size:], suffix[i+1][:])
			digest := sha256.Sum256(mask[:])
			out = append(out, wordShape{id: patternID(digest[:16]), index: i})
		}
		prefix = extendShape(prefix, t, &scratch)
	}
	return out
}

func notLetter(r rune) bool { return !unicode.IsLetter(r) }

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

func (m *Model) wordPattern(shapes []wordShape) patternID {
	var found patternID
	for _, shape := range shapes {
		if m.patterns[shape.id] != nil {
			if found != (patternID{}) {
				return patternID{}
			}
			found = shape.id
		}
	}
	return found
}

func (b *builder) learnWord(id patternID, tokens []token, shapes []wordShape) bool {
	m := b.model
	var selected wordShape
	var original patternID
	var seed *learnedPattern
	for _, shape := range shapes {
		index := binary.LittleEndian.Uint64(shape.id[:8]) % uint64(len(m.wordHints))
		hint := m.wordHints[index]
		m.wordHints[index] = wordHint{shape: shape.id, exact: id}
		if hint.shape != shape.id || hint.exact == id {
			continue
		}
		p := m.patterns[hint.exact]
		if p == nil {
			p = m.candidates[hint.exact].pattern
		}
		if p != nil && len(p.fields) < maxFields {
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
	p.label = label(tokens, selected.index)
	slot := uint16(3 * selected.index)
	index := 0
	for index < len(p.fields) && p.fields[index].slot < slot {
		index++
	}
	p.fields = slices.Insert(p.fields, index, learnedField{slot: slot, kind: String, varies: true})
	p.observe(tokens)
	pos := slices.Index(m.catalogOrder[:], original)
	if pos < 0 {
		m.removeCandidate(original, m.candidates[original])
		pos = m.nextPattern
		m.nextPattern = (pos + 1) % len(m.catalogOrder)
	}
	b.publishPattern(selected.id, p, pos)
	m.learnedWords = true
	return true
}
