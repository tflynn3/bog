package patterns

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"unicode/utf8"

	"bog/internal/store"
)

// ShapeKey identifies one lexical shape independently of a learned model.
// Lines outside the lexer's bounds use a separate exact-line identity.
type ShapeKey struct {
	id      patternID
	literal bool
}

// Compare provides a stable tie-breaker for shapes with the same label.
func (k ShapeKey) Compare(other ShapeKey) int {
	if k.literal != other.literal {
		if k.literal {
			return 1
		}
		return -1
	}
	return bytes.Compare(k.id[:], other.id[:])
}

// MaxShapeLabelBytes bounds the display labels returned by DescribeShape.
const MaxShapeLabelBytes = maxLabel + len("…")

// IdentifyShape uses the bounded pattern lexer with stable HTTP route prefixes.
func IdentifyShape(line string, work *store.QueryWork) (ShapeKey, error) {
	if err := chargeShape(line, work); err != nil {
		return ShapeKey{}, err
	}
	var scratch [maxTokens]token
	if tokens, ok := lex(line, &scratch, true); ok {
		return ShapeKey{id: shapeID(tokens)}, nil
	}
	// Hash the exact line in chunks to avoid a line-sized conversion buffer.
	hash := sha256.New()
	var chunk [4096]byte
	for len(line) > 0 {
		n := copy(chunk[:], line)
		if _, err := hash.Write(chunk[:n]); err != nil {
			return ShapeKey{}, err
		}
		line = line[n:]
	}
	var digest [sha256.Size]byte
	sum := hash.Sum(digest[:0])
	return ShapeKey{id: patternID(sum[:16]), literal: true}, nil
}

// DescribeShape returns a bounded, owned display label for a line. The label
// can coincide for distinct shapes and should not be used as a map key.
func DescribeShape(line string, work *store.QueryWork) (string, error) {
	if err := chargeShape(line, work); err != nil {
		return "", err
	}
	var scratch [maxTokens]token
	if tokens, ok := lex(line, &scratch, true); ok {
		return label(tokens, nil), nil
	}
	if line == "" {
		return "Empty line", nil
	}
	if len(line) <= maxLabel {
		return strings.Clone(line), nil
	}
	n := maxLabel
	for n > 0 && !utf8.RuneStart(line[n]) {
		n--
	}
	return line[:n] + "…", nil
}

func chargeShape(line string, work *store.QueryWork) error {
	// Include the envelope probe, token classification, and encoding or
	// hashing. The lexer may examine a byte several times.
	return work.Charge(1, 16*uint64(len(line)))
}
