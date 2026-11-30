package ingest

import (
	"crypto/sha256"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
)

const (
	// MaxMappingBytes bounds the input read during configuration.
	MaxMappingBytes        = 1 << 20
	maxMappingRules        = 128
	maxMappingCaptures     = 64
	maxMappingProgram      = 2048
	maxMappingProgramTotal = 32768
)

type mappingFile struct {
	Mappings []mappingDefinition `json:"mappings"`
}

type mappingDefinition struct {
	ClassUID int                       `json:"class_uid"`
	Pattern  string                    `json:"pattern"`
	Fields   map[string]jsontext.Value `json:"fields"`
}

// CompileEventMappings validates a JSON mapping file and returns its immutable
// projection policy. Rule order defines precedence among local projections.
func CompileEventMappings(data []byte) (*EventProjector, error) {
	if len(data) > MaxMappingBytes {
		return nil, fmt.Errorf("mappings file exceeds %d bytes", MaxMappingBytes)
	}
	var config mappingFile
	if err := json.Unmarshal(data, &config, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("invalid mappings JSON: %w", err)
	}
	if config.Mappings == nil {
		return nil, errors.New("expected a mappings array")
	}
	if len(config.Mappings) > maxMappingRules {
		return nil, fmt.Errorf("mappings array exceeds %d rules", maxMappingRules)
	}
	if len(config.Mappings) == 0 {
		return &EventProjector{}, nil
	}

	p := &EventProjector{rules: make([]eventMapping, 0, len(config.Mappings))}
	totalWidth := 0
	for i, def := range config.Mappings {
		rule, width, scratch, err := compileMapping(def)
		if err != nil {
			return nil, fmt.Errorf("mapping rule %d: %w", i+1, err)
		}
		totalWidth += width
		if totalWidth > maxMappingProgramTotal {
			return nil, fmt.Errorf("mapping rule %d pattern exceeds the combined pattern complexity limit", i+1)
		}
		p.rules = append(p.rules, rule)
		p.scratchBytes = max(p.scratchBytes, scratch)
	}
	// Canonical JSON keeps equivalent formatting and object order from
	// invalidating a cache. The mappings array remains in evaluation order.
	canonical := jsontext.Value(slices.Clone(data))
	if err := canonical.Canonicalize(); err != nil {
		return nil, fmt.Errorf("canonicalize mappings: %w", err)
	}
	identityInput := append([]byte(EventIndexVersion+AuditProjectionVersion+localProjectionVersion), canonical...)
	p.identity = sha256.Sum256(identityInput)
	return p, nil
}

func compileMapping(def mappingDefinition) (eventMapping, int, uint64, error) {
	var rule eventMapping
	required := requiredMappingFields(def.ClassUID)
	if required == nil {
		return rule, 0, 0, fmt.Errorf("unsupported class_uid %d", def.ClassUID)
	}
	if def.Pattern == "" {
		return rule, 0, 0, errors.New("pattern must be a nonempty string")
	}
	if def.Fields == nil {
		return rule, 0, 0, errors.New("fields must be an object")
	}
	for _, name := range required {
		if _, ok := def.Fields[name]; !ok {
			return rule, 0, 0, fmt.Errorf("missing field %q for class_uid %d", name, def.ClassUID)
		}
	}
	parsed, err := syntax.Parse(def.Pattern, syntax.Perl)
	if err != nil {
		return rule, 0, 0, fmt.Errorf("invalid pattern: %w", err)
	}
	numCaptures := parsed.MaxCap()
	if numCaptures > maxMappingCaptures {
		return rule, 0, 0, fmt.Errorf("pattern exceeds %d capture groups", maxMappingCaptures)
	}
	program, err := syntax.Compile(parsed.Simplify())
	if err != nil {
		return rule, 0, 0, fmt.Errorf("compile pattern: %w", err)
	}
	if len(program.Inst) > maxMappingProgram {
		return rule, 0, 0, errors.New("pattern exceeds the compiled instruction limit")
	}
	width := len(program.Inst)
	for _, inst := range program.Inst {
		width += len(inst.Rune)
	}
	pattern, err := regexp.Compile(def.Pattern)
	if err != nil {
		return rule, 0, 0, fmt.Errorf("compile pattern: %w", err)
	}
	names := make(map[string]int)
	for i, name := range pattern.SubexpNames() {
		if name == "" {
			continue
		}
		if _, exists := names[name]; exists {
			return rule, 0, 0, fmt.Errorf("pattern has duplicate named capture %q", name)
		}
		names[name] = i
	}

	rule.pattern = pattern
	rule.literals.ClassUID = def.ClassUID
	for _, name := range slices.Sorted(maps.Keys(def.Fields)) {
		field, ok := mappingFields[name]
		if !ok || !field.allowed(def.ClassUID) {
			return rule, 0, 0, fmt.Errorf("field %q is unsupported for class_uid %d", name, def.ClassUID)
		}
		if err := rule.addField(field, def.Fields[name], names); err != nil {
			return rule, 0, 0, fmt.Errorf("field %q: %w", name, err)
		}
	}
	captureSlots := 2 * (numCaptures + 1)
	// Meter rune tests, capture slot updates, and validation of captured text
	// over an upper bound on the number of input runes and the end position.
	rule.workPerByte = uint64(width + len(program.Inst)*captureSlots + len(rule.captures))
	// Include queue size-class rounding, both thread queues and their
	// capture vectors, stack scratch, and the returned match indices.
	scratch := 8192 + uint64(len(program.Inst))*(256+32*uint64(captureSlots))
	return rule, width, scratch, nil
}

func (r *eventMapping) addField(field mappingField, raw jsontext.Value, names map[string]int) error {
	if raw.Kind() == '"' {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		if strings.Contains(value, "${") {
			if !strings.HasPrefix(value, "${") || !strings.HasSuffix(value, "}") {
				return errors.New("expected a literal or a single ${name} capture reference")
			}
			name := value[2 : len(value)-1]
			index, ok := names[name]
			if !ok {
				return fmt.Errorf("unknown capture %q", name)
			}
			r.captures = append(r.captures, eventCaptureField{field: field, index: 2 * index})
			return nil
		}
		if field.numeric() {
			return errors.New("expected an integer literal or a capture reference")
		}
		if !field.setText(&r.literals, value) {
			return fmt.Errorf("invalid string literal %q", value)
		}
		return nil
	}
	if !field.numeric() {
		return errors.New("expected a string literal or a capture reference")
	}
	var n int
	if raw.Kind() != '0' || json.Unmarshal(raw, &n) != nil {
		return errors.New("expected an integer literal or a capture reference")
	}
	if !field.setNumber(&r.literals, n) {
		return fmt.Errorf("integer literal %d is outside the supported domain", n)
	}
	return nil
}
