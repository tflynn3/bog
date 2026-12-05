package ingest

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/maphash"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	Authentication = 3002
	HTTPActivity   = 4002
	Success        = 1
	Failure        = 2
)

// Event contains the fields Bog maps from the two supported log formats.
type Event struct {
	ClassUID int
	SourceIP string
	User     string
	Status   int
	Method   string
	Path     string
	Code     int
}

// EventFilter describes the exact predicates for a single event class.
// An empty string or zero means the corresponding predicate is absent.
type EventFilter struct {
	ClassUID int
	User     string
	Status   int
	Path     string
	Code     int
}

func (f EventFilter) Matches(e Event) bool {
	return f.ClassUID == e.ClassUID &&
		(f.User == "" || f.User == e.User) &&
		(f.Status == 0 || f.Status == e.Status) &&
		(f.Path == "" || f.Path == e.Path) &&
		(f.Code == 0 || f.Code == e.Code)
}

const httpMethodPattern = "[!#$%&'*+.^_\x60|~0-9A-Za-z-]+"

var (
	sshFingerprint = regexp.MustCompile(`^: [^[:space:]]+ (?:SHA256|MD5):[^[:space:]]+$`)
	httpMethod     = regexp.MustCompile("^" + httpMethodPattern + "$")
)

// MapEvent recognizes OpenSSH password and public-key sign-ins in traditional
// syslog and requests in Common Log Format. The ingest timestamp is authoritative.
func MapEvent(line string) (Event, bool) {
	mapped, ok := extractEvent(line)
	return mapped.event, ok
}

// Keep the timeline identifiers alongside the fields extracted by the shared
// validators. Host and query content do not affect the event posting keys.
type eventFields struct {
	event     Event
	sshHost   string
	httpQuery string
}

func extractEvent(line string) (eventFields, bool) {
	return (*eventStamps)(nil).extract(line)
}

// Cache only stamps that passed the same parser used by single-row callers.
// The fixed backing does not retain the raw line.
type eventStamp struct {
	value [32]byte
	size  int
}

func (s *eventStamp) valid(layout, value string) bool {
	if s != nil && s.size != 0 && value == string(s.value[:s.size]) {
		return true
	}
	if _, err := time.Parse(layout, value); err != nil {
		return false
	}
	if s != nil && len(value) <= len(s.value) {
		s.size = copy(s.value[:], value)
	}
	return true
}

type eventStamps struct{ ssh, common eventStamp }

func (s *eventStamps) extract(line string) (eventFields, bool) {
	if len(line) == 0 {
		return eventFields{}, false
	}
	var ssh, common *eventStamp
	if s != nil {
		ssh, common = &s.ssh, &s.common
	}
	switch line[0] {
	case 'J', 'F', 'M', 'A', 'S', 'O', 'N', 'D':
		if event, ok := mapSSHSignIn(line, ssh); ok {
			return event, true
		}
	}
	// A bare IPv4 or IPv6 address has a decimal or hexadecimal first
	// digit, or starts with an IPv6 compression marker.
	first := line[0]
	lower := first | 0x20
	if (first < '0' || first > '9') && (lower < 'a' || lower > 'f') && first != ':' {
		return eventFields{}, false
	}
	return mapCommonLog(line, common)
}

func mapSSHSignIn(line string, dates *eventStamp) (eventFields, bool) {
	stamp, host, tail, ok := sshParts(line)
	if !ok {
		return eventFields{}, false
	}
	outcome, tail, _ := strings.Cut(tail, " ")
	status := Failure
	if outcome == "Accepted" {
		status = Success
	} else if outcome != "Failed" {
		return eventFields{}, false
	}
	method, tail, ok := strings.Cut(tail, " for ")
	if !ok || method != "password" && method != "publickey" {
		return eventFields{}, false
	}
	tail, invalidUser := strings.CutPrefix(tail, "invalid user ")
	user, tail, ok := strings.Cut(tail, " from ")
	if !ok || user == "" || strings.ContainsAny(user, " \t\r\n\v\f") || invalidUser && status == Success {
		return eventFields{}, false
	}
	address, tail, ok := strings.Cut(tail, " port ")
	if !ok {
		return eventFields{}, false
	}
	portText, suffix, ok := strings.Cut(tail, " ssh2")
	if !ok || suffix != "" && (method != "publickey" || !sshFingerprint.MatchString(suffix)) {
		return eventFields{}, false
	}
	ip := NormalizeIP(address)
	if ip == "" {
		return eventFields{}, false
	}
	if !dates.valid(time.Stamp, stamp) {
		return eventFields{}, false
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 {
		return eventFields{}, false
	}
	return eventFields{
		event:   Event{ClassUID: Authentication, SourceIP: ip, User: user, Status: status},
		sshHost: host,
	}, true
}

func sshParts(line string) (stamp, host, tail string, ok bool) {
	// Read the fixed syslog timestamp and hostname before identifying
	// the sshd process. This keeps hostnames that begin with sshd[ valid.
	if len(line) < 18 || line[0] < 'A' || line[0] > 'Z' ||
		line[1] < 'a' || line[1] > 'z' || line[2] < 'a' || line[2] > 'z' || line[3] != ' ' {
		return "", "", "", false
	}
	day := strings.TrimLeft(line[3:], " ")
	day, rest, ok := strings.Cut(day, " ")
	if !ok || len(day) > 2 || !commonLogDigits(day) || len(rest) < 10 || rest[2] != ':' ||
		rest[5] != ':' || rest[8] != ' ' || !commonLogDigits(rest[:2]) ||
		!commonLogDigits(rest[3:5]) || !commonLogDigits(rest[6:8]) {
		return "", "", "", false
	}
	stamp = line[:len(line)-len(rest)+8]
	host, rest, ok = strings.Cut(rest[9:], " ")
	if !ok || host == "" || strings.ContainsAny(host, "\t\n\f\r") {
		return "", "", "", false
	}
	rest, ok = strings.CutPrefix(rest, "sshd[")
	if !ok {
		return "", "", "", false
	}
	pid, tail, ok := strings.Cut(rest, "]: ")
	return stamp, host, tail, ok && commonLogDigits(pid)
}

type commonLogFields struct {
	host, method, path, query string
	code                      int
}

func parseCommonLog(line string) (commonLogFields, bool) {
	host, identity, ok := commonLogWord(line)
	if !ok {
		return commonLogFields{}, false
	}
	return parseCommonLogFields(host, identity, nil)
}

func parseCommonLogFields(host, identity string, dates *eventStamp) (commonLogFields, bool) {
	_, user, ok := commonLogWord(identity)
	if !ok {
		return commonLogFields{}, false
	}
	_, date, ok := commonLogWord(user)
	if !ok || !strings.HasPrefix(date, "[") {
		return commonLogFields{}, false
	}
	stamp, request, ok := strings.Cut(date[1:], `] "`)
	if !ok {
		return commonLogFields{}, false
	}
	method, target, ok := commonLogWord(request)
	if !ok || !validCommonLogMethod(method) {
		return commonLogFields{}, false
	}
	path, version, ok := commonLogWord(target)
	if !ok || path[0] != '/' || strings.Contains(path, `"`) {
		return commonLogFields{}, false
	}
	protocol, response, ok := strings.Cut(version, `" `)
	if !ok || !strings.HasPrefix(protocol, "HTTP/") {
		return commonLogFields{}, false
	}
	major, minor, ok := strings.Cut(protocol[len("HTTP/"):], ".")
	if !ok || !commonLogDigits(major) || !commonLogDigits(minor) {
		return commonLogFields{}, false
	}
	status, size, ok := strings.Cut(response, " ")
	if !ok || len(status) != 3 || status[0] < '1' || status[0] > '5' ||
		!commonLogDigits(status) || size != "-" && !commonLogDigits(size) {
		return commonLogFields{}, false
	}
	if !dates.valid("02/Jan/2006:15:04:05 -0700", stamp) {
		return commonLogFields{}, false
	}
	code := int(status[0]-'0')*100 + int(status[1]-'0')*10 + int(status[2]-'0')
	path, query, _ := strings.Cut(path, "?")
	return commonLogFields{host: host, method: method, path: path, query: query, code: code}, true
}

func commonLogWord(s string) (word, rest string, ok bool) {
	word, rest, ok = strings.Cut(s, " ")
	return word, rest, ok && word != "" && !strings.ContainsAny(word, "\t\n\f\r")
}

func commonLogDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) != 0
}

func validCommonLogMethod(s string) bool {
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+.^_`|~-", c) >= 0:
		default:
			return false
		}
	}
	return true
}

func mapCommonLog(line string, dates *eventStamp) (eventFields, bool) {
	host, identity, ok := strings.Cut(line, " ")
	// OCSF requires a source IP. Reject tokens that cannot be IPv4 or
	// IPv6 before parsing the remaining fields; NormalizeIP validates
	// the whole host after the request fields are recognized.
	if !ok || strings.IndexByte(host, '.') < 0 && strings.IndexByte(host, ':') < 0 {
		return eventFields{}, false
	}
	fields, ok := parseCommonLogFields(host, identity, dates)
	if !ok {
		return eventFields{}, false
	}
	ip := NormalizeIP(fields.host)
	if ip == "" {
		return eventFields{}, false
	}
	return eventFields{
		event:     Event{ClassUID: HTTPActivity, SourceIP: ip, Method: fields.method, Path: fields.path, Code: fields.code},
		httpQuery: fields.query,
	}, true
}

// IndexKey covers every permitted predicate combination with one lookup.
// Storage checks exact predicates on the retrieved row to handle collisions.
func (f EventFilter) IndexKey() uint64 {
	value, number := f.User, f.Status
	if f.ClassUID == HTTPActivity {
		value, number = f.Path, f.Code
	}
	var text [32]byte
	if value != "" {
		text = sha256.Sum256([]byte(value))
	}
	return eventKey(f.ClassUID, number, text)
}

func eventKey(class, number int, text [32]byte) uint64 {
	// Hash the text separately so the combination has fixed, unambiguous fields.
	var b [36]byte
	binary.LittleEndian.PutUint16(b[:], uint16(class))
	binary.LittleEndian.PutUint16(b[2:], uint16(number))
	copy(b[4:], text[:])
	sum := sha256.Sum256(b[:])
	return binary.LittleEndian.Uint64(sum[:]) &^ SourceIPKeyBit
}

var (
	authClassKeys = [3]uint64{
		eventKey(Authentication, 0, [32]byte{}),
		eventKey(Authentication, Success, [32]byte{}),
		eventKey(Authentication, Failure, [32]byte{}),
	}
	httpClassKeys = func() [600]uint64 {
		var keys [600]uint64
		for code := range keys {
			keys[code] = eventKey(HTTPActivity, code, [32]byte{})
		}
		return keys
	}()
)

func classAndNumberKeys(class, number int) (uint64, uint64) {
	switch {
	case class == Authentication && number >= 0 && number < len(authClassKeys):
		return authClassKeys[0], authClassKeys[number]
	case class == HTTPActivity && number >= 0 && number < len(httpClassKeys):
		return httpClassKeys[0], httpClassKeys[number]
	case class == ProcessActivity && number == 0:
		return processClassKey, processClassKey
	case class == AccountChange && number == 0:
		return accountClassKey, accountClassKey
	default:
		return eventKey(class, 0, [32]byte{}), eventKey(class, number, [32]byte{})
	}
}

func (e Event) indexKeys() [4]uint64 {
	value, number := e.User, e.Status
	if e.ClassUID == HTTPActivity {
		value, number = e.Path, e.Code
	}
	class, numeric := classAndNumberKeys(e.ClassUID, number)
	if value == "" {
		return [4]uint64{class, class, numeric, numeric}
	}
	text := sha256.Sum256([]byte(value))
	textKey := eventKey(e.ClassUID, 0, text)
	combined := textKey
	if number != 0 {
		combined = eventKey(e.ClassUID, number, text)
	}
	return [4]uint64{class, textKey, combined, numeric}
}

// Tail postings are process-private and rebuilt from the committed raw
// frames on restart. Use a seeded text hash for that index, independently
// of the stable keys written to retained checkpoint sidecars.
var tailEventTextSeed = maphash.MakeSeed()

func (f EventFilter) tailIndexKey() uint64 {
	value, number := f.User, f.Status
	if f.ClassUID == HTTPActivity {
		value, number = f.Path, f.Code
	}
	_, numeric := classAndNumberKeys(f.ClassUID, number)
	if value == "" {
		return numeric
	}
	return tailEventTextKey(numeric, maphash.String(tailEventTextSeed, value))
}

func tailEventTextKey(numeric, text uint64) uint64 {
	return (numeric ^ text) &^ SourceIPKeyBit
}

func (e Event) tailIndexKeys() [4]uint64 {
	value, number := e.User, e.Status
	if e.ClassUID == HTTPActivity {
		value, number = e.Path, e.Code
	}
	class, numeric := classAndNumberKeys(e.ClassUID, number)
	if value == "" {
		return [4]uint64{class, class, numeric, numeric}
	}
	text := maphash.String(tailEventTextSeed, value)
	return [4]uint64{class, tailEventTextKey(class, text), tailEventTextKey(numeric, text), numeric}
}
