package ingest

import (
	"crypto/sha256"
	"regexp"
	"strings"
	"unicode/utf8"

	"bog/internal/store"
)

const localProjectionVersion = "LOCAL001"

// EventProjector is an immutable, concurrently usable projection policy.
// A nil or zero projector uses the built-in projections.
type EventProjector struct {
	rules        []eventMapping
	identity     [sha256.Size]byte
	scratchBytes uint64
}

var builtInIdentity = sha256.Sum256([]byte(EventIndexVersion + AuditProjectionVersion))

// MappingIdentity identifies the projection policy for derived indexes. It
// includes the built-in revisions and the ordered compiled mapping definition.
func (p *EventProjector) MappingIdentity() [sha256.Size]byte {
	if p == nil || len(p.rules) == 0 {
		return builtInIdentity
	}
	return p.identity
}

// ScanScratchBytes bounds additional scratch for evaluating local patterns on
// one row. Rules are tried sequentially and capture values borrow the raw line.
func (p *EventProjector) ScanScratchBytes() uint64 {
	if p == nil {
		return 0
	}
	return p.scratchBytes
}

// Project derives the first valid event, with built-ins taking precedence.
func (p *EventProjector) Project(line string) (OCSFEvent, bool) {
	return p.project(line, nil)
}

// ProjectionBatch reuses validation of repeated log timestamps. Use a
// separate zero-valued batch for each serial stream of raw lines.
type ProjectionBatch struct{ stamps eventStamps }

func (b *ProjectionBatch) Project(p *EventProjector, line string) (OCSFEvent, bool) {
	return p.project(line, &b.stamps)
}

func (p *EventProjector) project(line string, stamps *eventStamps) (OCSFEvent, bool) {
	event, ok := stamps.project(line)
	if !ok && p != nil && len(p.rules) != 0 {
		event, ok, _ = p.projectMappings(line, nil) // A nil meter cannot fail.
	}
	return event, ok
}

// ProjectWithWork meters projection while sharing the batch's timestamp cache.
func (b *ProjectionBatch) ProjectWithWork(p *EventProjector, line string, work *store.QueryWork) (OCSFEvent, bool, error) {
	return p.projectWithWork(line, work, &b.stamps)
}

// ProjectWithWork charges for built-in mapping and each local pattern attempted
// before evaluating it. Work exhaustion and cancellation abort projection.
func (p *EventProjector) ProjectWithWork(line string, work *store.QueryWork) (OCSFEvent, bool, error) {
	return p.projectWithWork(line, work, nil)
}

func (p *EventProjector) projectWithWork(line string, work *store.QueryWork, stamps *eventStamps) (OCSFEvent, bool, error) {
	if err := work.Charge(uint64(len(line))); err != nil {
		return OCSFEvent{}, false, err
	}
	if event, ok := stamps.project(line); ok {
		return event, true, nil
	}
	return p.projectMappings(line, work)
}

func (p *EventProjector) projectMappings(line string, work *store.QueryWork) (OCSFEvent, bool, error) {
	if p != nil {
		for _, rule := range p.rules {
			if err := work.Charge(rule.workPerByte * (uint64(len(line)) + 1)); err != nil {
				return OCSFEvent{}, false, err
			}
			if event, ok := rule.project(line); ok {
				return event, true, nil
			}
		}
	}
	return OCSFEvent{}, false, nil
}

type eventMapping struct {
	pattern     *regexp.Regexp
	workPerByte uint64
	literals    OCSFEvent
	captures    []eventCaptureField
}

type eventCaptureField struct {
	field mappingField
	index int // First of two byte offsets in the submatch index.
}

func (r *eventMapping) project(line string) (OCSFEvent, bool) {
	// RuneReader matching uses Go's one-pass or NFA engine, whose scratch is
	// bounded by the program and capture count regardless of the line length.
	match := r.pattern.FindReaderSubmatchIndex(strings.NewReader(line))
	if match == nil {
		return OCSFEvent{}, false
	}
	event := r.literals
	for _, capture := range r.captures {
		start, end := match[capture.index], match[capture.index+1]
		if start < 0 || !capture.field.setCapture(&event, line[start:end]) {
			return OCSFEvent{}, false
		}
	}
	return event, true
}

type mappingField uint8

const (
	fieldIP mappingField = iota
	fieldUser
	fieldStatus
	fieldMethod
	fieldPath
	fieldCode
	fieldActivity
	fieldActorUID
	fieldUserUID
	fieldCommand
)

var mappingFields = map[string]mappingField{
	"src_endpoint.ip":          fieldIP,
	"user.name":                fieldUser,
	"status_id":                fieldStatus,
	"http_request.http_method": fieldMethod,
	"http_request.url.path":    fieldPath,
	"http_response.code":       fieldCode,
	"activity_id":              fieldActivity,
	"actor.user.uid":           fieldActorUID,
	"user.uid":                 fieldUserUID,
	"process.cmd_line":         fieldCommand,
}

func (f mappingField) allowed(classUID int) bool {
	switch f {
	case fieldIP:
		return true
	case fieldUser:
		return classUID == Authentication || classUID == AccountChange
	case fieldStatus:
		return classUID != HTTPActivity
	case fieldMethod, fieldPath, fieldCode:
		return classUID == HTTPActivity
	case fieldActivity, fieldActorUID:
		return classUID == ProcessActivity || classUID == AccountChange
	case fieldUserUID:
		return classUID == AccountChange
	case fieldCommand:
		return classUID == ProcessActivity
	}
	return false
}

func requiredMappingFields(classUID int) []string {
	switch classUID {
	case Authentication:
		return []string{"user.name", "status_id"}
	case HTTPActivity:
		return []string{"http_request.http_method", "http_request.url.path", "http_response.code"}
	case ProcessActivity:
		return []string{"activity_id", "process.cmd_line"}
	case AccountChange:
		return []string{"activity_id"}
	default:
		return nil
	}
}

func (f mappingField) numeric() bool {
	return f == fieldStatus || f == fieldCode || f == fieldActivity
}

func (f mappingField) setCapture(event *OCSFEvent, value string) bool {
	if !f.numeric() {
		return f.setText(event, value)
	}
	// Parse unsigned decimal captures without allocating an error that copies
	// an invalid or oversized field. All supported numeric domains end at 599.
	n := 0
	for i := range len(value) {
		digit := value[i] - '0'
		if digit > 9 || n > 59 {
			return false
		}
		n = n*10 + int(digit)
	}
	return f.setNumber(event, n)
}

func (f mappingField) setNumber(event *OCSFEvent, n int) bool {
	switch f {
	case fieldStatus:
		if n == Success || n == Failure {
			event.Status = n
			return true
		}
	case fieldCode:
		if 100 <= n && n <= 599 {
			event.Code = n
			return true
		}
	case fieldActivity:
		if n == 1 || (event.ClassUID == AccountChange && n == DeleteAccount) {
			event.ActivityID = n
			return true
		}
	}
	return false
}

func (f mappingField) setText(event *OCSFEvent, value string) bool {
	if value == "" || !utf8.ValidString(value) {
		return false
	}
	switch f {
	case fieldIP:
		event.SourceIP = NormalizeIP(value)
		return event.SourceIP != ""
	case fieldUser:
		event.User = value
	case fieldMethod:
		if !httpMethod.MatchString(value) {
			return false
		}
		event.Method = value
	case fieldPath:
		event.Path = value
	case fieldActorUID:
		event.ActorUID = value
	case fieldUserUID:
		event.UserUID = value
	case fieldCommand:
		event.CommandLine = value
	}
	return true
}
