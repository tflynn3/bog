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
	sshSignIn = regexp.MustCompile(`^([A-Z][a-z]{2} +[0-9]{1,2} [0-9]{2}:[0-9]{2}:[0-9]{2}) ([^[:space:]]+) sshd\[[0-9]+\]: ` +
		`(Accepted|Failed) (password|publickey) for (invalid user )?([^[:space:]]+) from ([0-9A-Fa-f:.]+) port ([0-9]+) ssh2` +
		`(: [^[:space:]]+ (?:SHA256|MD5):[^[:space:]]+)?$`)
	commonLog  = regexp.MustCompile(`^([^[:space:]]+) [^[:space:]]+ [^[:space:]]+ \[([^\]\r\n]+)\] "(` + httpMethodPattern + `) (/[^[:space:]"]*) HTTP/[0-9]+\.[0-9]+" ([0-9]{3}) ([0-9]+|-)$`)
	httpMethod = regexp.MustCompile("^" + httpMethodPattern + "$")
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
	m := sshSignIn.FindStringSubmatch(line)
	if m == nil {
		return eventFields{}, false
	}
	stamp, host, outcome, method := m[1], m[2], m[3], m[4]
	invalidUser, user, address, portText, fingerprint := m[5], m[6], m[7], m[8], m[9]
	ip := NormalizeIP(address)
	if ip == "" || method == "password" && fingerprint != "" {
		return eventFields{}, false
	}
	if _, err := time.Parse(time.Stamp, stamp); err != nil {
		return eventFields{}, false
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 {
		return eventFields{}, false
	}
	status := Failure
	if outcome == "Accepted" {
		if invalidUser != "" {
			return eventFields{}, false
		}
		status = Success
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
	// Hash the text separately so the combination has fixed, unambiguous fields.
	var b [36]byte
	binary.LittleEndian.PutUint16(b[:], uint16(f.ClassUID))
	binary.LittleEndian.PutUint16(b[2:], uint16(number))
	if value != "" {
		sum := sha256.Sum256([]byte(value))
		copy(b[4:], sum[:])
	}
	sum := sha256.Sum256(b[:])
	return binary.LittleEndian.Uint64(sum[:])
}

func (e Event) indexKeys() [4]uint64 {
	f := EventFilter{ClassUID: e.ClassUID}
	class := f.IndexKey()
	f.User, f.Path = e.User, e.Path
	text := f.IndexKey()
	f.Status, f.Code = e.Status, e.Code
	both := f.IndexKey()
	f.User, f.Path = "", ""
	return [4]uint64{class, text, both, f.IndexKey()}
}
