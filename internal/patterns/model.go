package patterns

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"maps"
	"math/bits"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

const (
	maxPatterns   = 1024
	maxCandidates = 1024
	maxFields     = 48
	maxLabel      = 192
)

type Type string

const (
	Integer Type = "integer"
	IPv4    Type = "ipv4"
	String  Type = "string"
)

type Field struct {
	ID    string
	Label string
	Type  Type
}

type Template struct {
	ID     string
	Label  string
	Fields []Field
}

type Value struct {
	ID    string `json:"id"`
	Type  Type   `json:"type"`
	Value any    `json:"value"`
	Label string `json:"-"`
}

type patternID [16]byte

func (id patternID) String() string { return hex.EncodeToString(id[:]) }

type learnedField struct {
	fingerprint uint64
	slot        uint16 // Three slots per token: the whole value and two optional components.
	kind        Type
	label       string
	varies      bool
}

type learnedPattern struct {
	label  string
	fields []learnedField
}

// Model is an immutable snapshot for one committed prefix. Readers may keep
// the pointer while the learner publishes a successor.
type Model struct {
	through uint64

	// Keep probation separate so one-off messages cannot crowd recurring
	// patterns out of the catalog. Each ring replaces its oldest admission.
	patterns      map[patternID]*learnedPattern
	catalogOrder  [maxPatterns]patternID
	nextPattern   int
	candidates    map[patternID]candidate
	pendingOrder  [maxCandidates]patternID
	nextCandidate int
	wordHints     [maxPositionalSlots][maxCandidates]wordHint
	learnedWords  [maxPositionalSlots]bool
}

type candidate struct {
	pattern *learnedPattern
	index   int
}

func newModel() *Model {
	return &Model{patterns: make(map[patternID]*learnedPattern), candidates: make(map[patternID]candidate)}
}

func (m *Model) Through() uint64 { return m.through }

func (m *Model) Catalog() []Template {
	catalog := make([]Template, 0, len(m.patterns))
	for id, p := range m.patterns {
		t := Template{ID: id.String(), Label: p.label}
		for _, f := range p.fields {
			if f.varies {
				t.Fields = append(t.Fields, Field{ID: fieldID(f.slot), Label: f.displayLabel(len(t.Fields)), Type: f.kind})
			}
		}
		catalog = append(catalog, t)
	}
	slices.SortFunc(catalog, func(a, b Template) int {
		if order := strings.Compare(a.Label, b.Label); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
	return catalog
}

// CatalogBounds covers the returned strings, slice allocations and label sort.
func (m *Model) CatalogBounds() (work, scanBytes uint64) {
	n := uint64(len(m.patterns))
	return n * (4*maxFields + 2*maxLabel*uint64(bits.Len64(n))), 4096 + n*(maxLabel+256*maxFields)
}

type Predicate struct {
	pattern patternID
	field   uint16
	kind    Type
	text    string
	number  int64
	ip      netip.Addr
	hasID   bool
	gte     bool
}

func (m *Model) Predicate(pattern, field, op, value string) (Predicate, error) {
	var p Predicate
	if pattern == "" {
		return p, nil
	}
	p.hasID = true
	if len(pattern) != hex.EncodedLen(len(p.pattern)) {
		return p, errors.New("invalid pattern")
	}
	if _, err := hex.Decode(p.pattern[:], []byte(pattern)); err != nil {
		return p, errors.New("invalid pattern")
	}
	if field == "" {
		return p, nil
	}
	model := m.patterns[p.pattern]
	if model == nil {
		return p, errors.New("unknown pattern")
	}
	for _, f := range model.fields {
		if f.varies && fieldID(f.slot) == field {
			p.field, p.kind = f.slot, f.kind
			break
		}
	}
	if p.kind == "" {
		return p, errors.New("unknown field")
	}
	p.gte = op == "gte"
	if p.gte && p.kind != Integer {
		return p, errors.New("gte requires an integer field")
	}
	switch p.kind {
	case Integer:
		number, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return p, errors.New("invalid integer value")
		}
		p.number = number
	case IPv4:
		ip, err := netip.ParseAddr(value)
		if err != nil || !ip.Is4() {
			return p, errors.New("invalid IPv4 value")
		}
		p.ip = ip
	case String:
		p.text = value
	}
	return p, nil
}

// MatchWork bounds span discovery, alignment, and the bytes hashed for
// positional masks, including hash prefixes and up to one mask per pair.
func (m *Model) MatchWork(line string) uint64 {
	if len(line) == 0 || len(line) > maxLine {
		return 0
	}
	n := uint64(min(len(line), maxTokens))
	size := uint64(len(line))
	digestPrefix := uint64(sha256.Size + 1)
	maskSize := uint64(1 + 2*sha256.Size)
	pass := 10*size + (2*digestPrefix+16)*n
	var work uint64
	if m.learnedWords[0] {
		work += pass + maskSize*n
	}
	if m.learnedWords[1] {
		work += pass + (size+digestPrefix)*n + (digestPrefix+maskSize)*n*(n-1)/2
	}
	return work
}

func (m *Model) Match(line string, p Predicate) (string, []Value, bool) {
	var scratch [maxTokens]token
	tokens, ok := tokenize(line, &scratch)
	if !ok {
		return "", nil, false
	}
	id := shapeID(tokens)
	model := m.patterns[id]
	if model == nil {
		shape := m.wordPattern(tokens)
		id = shape.id
		model = m.patterns[id]
		if model != nil {
			tokens = shape.alignedTokens(line, tokens)
		}
	}
	if model == nil || p.hasID && p.pattern != id {
		return "", nil, false
	}
	if p.kind != "" && !p.matches(slotValue(tokens, p.field)) {
		return "", nil, false
	}
	fields := make([]Value, 0, len(model.fields))
	for _, f := range model.fields {
		if !f.varies {
			continue
		}
		text := slotValue(tokens, f.slot)
		v := Value{ID: fieldID(f.slot), Type: f.kind, Value: text, Label: f.displayLabel(len(fields))}
		if f.kind == Integer {
			number, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				return "", nil, false
			}
			v.Value = number
		}
		fields = append(fields, v)
	}
	return id.String(), fields, true
}

func (p Predicate) matches(text string) bool {
	switch p.kind {
	case Integer:
		number, err := strconv.ParseInt(text, 10, 64)
		return err == nil && (number == p.number || p.gte && number > p.number)
	case IPv4:
		ip, err := netip.ParseAddr(text)
		return err == nil && ip == p.ip
	default:
		return text == p.text
	}
}

type builder struct {
	model *Model
	owned map[patternID]bool
}

func (m *Model) edit(through uint64) *builder {
	next := *m
	next.through = through
	next.patterns = maps.Clone(m.patterns)
	next.candidates = maps.Clone(m.candidates)
	return &builder{model: &next, owned: make(map[patternID]bool)}
}

func (b *builder) observe(line string) {
	var scratch [maxTokens]token
	tokens, ok := tokenize(line, &scratch)
	if !ok {
		return
	}
	id := shapeID(tokens)
	m := b.model
	if b.observePattern(id, tokens) {
		return
	}
	if shape := m.wordPattern(tokens); shape.id != (patternID{}) {
		b.observePattern(shape.id, shape.alignedTokens(line, tokens))
		return
	}
	if pending, ok := m.candidates[id]; ok {
		m.removeCandidate(id, pending)
		p := pending.pattern.clone()
		p.observe(tokens)
		b.publishPattern(id, p, m.nextPattern)
		m.nextPattern = (m.nextPattern + 1) % len(m.catalogOrder)
		return
	}
	if b.learnWords(id, line, tokens, 1) || b.learnWords(id, line, tokens, 2) {
		return
	}
	pos := m.nextCandidate
	delete(m.candidates, m.pendingOrder[pos])
	m.pendingOrder[pos] = id
	m.nextCandidate = (pos + 1) % len(m.pendingOrder)
	m.candidates[id] = candidate{pattern: infer(tokens), index: pos}
}

func (b *builder) observePattern(id patternID, tokens []token) bool {
	m := b.model
	p := m.patterns[id]
	if p == nil {
		return false
	}
	if !b.owned[id] {
		p = p.clone()
		m.patterns[id], b.owned[id] = p, true
	}
	p.observe(tokens)
	return true
}

func (m *Model) removeCandidate(id patternID, pending candidate) {
	delete(m.candidates, id)
	m.pendingOrder[pending.index] = patternID{}
}

func (b *builder) publishPattern(id patternID, p *learnedPattern, pos int) {
	m := b.model
	delete(m.patterns, m.catalogOrder[pos])
	delete(b.owned, m.catalogOrder[pos])
	m.catalogOrder[pos] = id
	m.patterns[id], b.owned[id] = p, true
}

func infer(tokens []token) *learnedPattern {
	p := &learnedPattern{label: label(tokens)}
	for i, t := range tokens {
		if !t.capture || len(p.fields) == maxFields {
			continue
		}
		field := learnField(uint16(3*i), t.text)
		if i >= 2 && tokens[i-1].text == "=" && !tokens[i-2].capture {
			key := tokens[i-2].text
			if len(key) <= 32 && !punctuation(key[0]) {
				field.label = strings.Clone(key)
			}
		}
		p.fields = append(p.fields, field)
		if t.dotted && len(p.fields)+2 <= maxFields {
			left, right, _ := strings.Cut(t.text, ".")
			p.fields = append(p.fields, learnField(uint16(3*i+1), left), learnField(uint16(3*i+2), right))
		}
	}
	return p
}

func (p *learnedPattern) clone() *learnedPattern {
	return &learnedPattern{label: p.label, fields: slices.Clone(p.fields)}
}

func shapeID(tokens []token) patternID {
	var scratch [maxLine + maxTokens*3]byte
	data := scratch[:0]
	for _, t := range tokens {
		switch {
		case t.capture:
			data = append(data, 1)
		default:
			data = append(data, 0)
			data = binary.LittleEndian.AppendUint16(data, uint16(len(t.text)))
			data = append(data, t.text...)
		}
	}
	digest := sha256.Sum256(data)
	return patternID(digest[:16])
}

func label(tokens []token) string {
	var out strings.Builder
	for _, t := range tokens {
		text := t.text
		if t.capture {
			text = "<*>"
		}
		if out.Len()+len(text)+1 > maxLabel {
			out.WriteString("…")
			break
		}
		if out.Len() != 0 {
			out.WriteByte(' ')
		}
		out.WriteString(text)
	}
	return out.String()
}

func (p *learnedPattern) observe(tokens []token) {
	kept := p.fields[:0]
	for _, f := range p.fields {
		if f.slot%3 != 0 && !tokens[f.slot/3].dotted {
			continue
		}
		v := slotValue(tokens, f.slot)
		if !f.varies {
			f.varies = f.fingerprint != fingerprint(v)
		}
		if f.kind != String && f.kind != valueType(v) {
			f.kind = String
		}
		kept = append(kept, f)
	}
	p.fields = kept
}

func (f learnedField) displayLabel(index int) string {
	if f.label != "" {
		return f.label
	}
	return "Field " + strconv.Itoa(index+1)
}

func fieldID(slot uint16) string { return "f" + strconv.Itoa(int(slot)) }

func learnField(slot uint16, value string) learnedField {
	return learnedField{slot: slot, fingerprint: fingerprint(value), kind: valueType(value)}
}

func fingerprint(s string) uint64 {
	digest := sha256.Sum256([]byte(s))
	return binary.LittleEndian.Uint64(digest[:8])
}

func slotValue(tokens []token, slot uint16) string {
	text := tokens[slot/3].text
	if slot%3 == 0 {
		return text
	}
	left, right, _ := strings.Cut(text, ".")
	if slot%3 == 1 {
		return left
	}
	return right
}

func valueType(s string) Type {
	digitsOnly := s
	if s != "" && (s[0] == '+' || s[0] == '-') {
		digitsOnly = s[1:]
	}
	if digits(digitsOnly) {
		if _, err := strconv.ParseInt(s, 10, 64); err == nil {
			return Integer
		}
	}
	if isIPv4(s) {
		return IPv4
	}
	return String
}
