package ingest

import (
	"crypto/sha256"
	"encoding/binary"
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
	sshHeader      = regexp.MustCompile(`^([A-Z][a-z]{2} +[0-9]{1,2} [0-9]{2}:[0-9]{2}:[0-9]{2}) ([^[:space:]]+) sshd\[[0-9]+\]: `)
	sshFingerprint = regexp.MustCompile(`^: [^[:space:]]+ (?:SHA256|MD5):[^[:space:]]+$`)
	commonLog      = regexp.MustCompile(`^([^[:space:]]+) [^[:space:]]+ [^[:space:]]+ \[([^\]\r\n]+)\] "(` + httpMethodPattern + `) (/[^[:space:]"]*) HTTP/[0-9]+\.[0-9]+" ([0-9]{3}) ([0-9]+|-)$`)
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
	if len(line) == 0 {
		return eventFields{}, false
	}
	switch line[0] {
	case 'J', 'F', 'M', 'A', 'S', 'O', 'N', 'D':
		if strings.Contains(line, " sshd[") {
			if event, ok := mapSSHSignIn(line); ok {
				return event, true
			}
		}
	}
	return mapCommonLog(line)
}

func mapSSHSignIn(line string) (eventFields, bool) {
	header := sshHeader.FindStringSubmatchIndex(line)
	if header == nil {
		return eventFields{}, false
	}
	stamp, host := line[header[2]:header[3]], line[header[4]:header[5]]
	outcome, tail, _ := strings.Cut(line[header[1]:], " ")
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
	if _, err := time.Parse(time.Stamp, stamp); err != nil {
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

type commonLogFields struct {
	host, method, path, query string
	code                      int
}

func parseCommonLog(line string) (commonLogFields, bool) {
	if !strings.Contains(line, " HTTP/") {
		return commonLogFields{}, false
	}
	m := commonLog.FindStringSubmatch(line)
	if m == nil {
		return commonLogFields{}, false
	}
	if _, err := time.Parse("02/Jan/2006:15:04:05 -0700", m[2]); err != nil {
		return commonLogFields{}, false
	}
	code, err := strconv.Atoi(m[5])
	if err != nil || code < 100 || code > 599 {
		return commonLogFields{}, false
	}
	path, query, _ := strings.Cut(m[4], "?")
	return commonLogFields{host: m[1], method: m[3], path: path, query: query, code: code}, true
}

func mapCommonLog(line string) (eventFields, bool) {
	fields, ok := parseCommonLog(line)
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
