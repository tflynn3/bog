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

var (
	sshSignIn = regexp.MustCompile(`^([A-Z][a-z]{2} +[0-9]{1,2} [0-9]{2}:[0-9]{2}:[0-9]{2}) [^[:space:]]+ sshd\[[0-9]+\]: ` +
		`(Accepted|Failed) (password|publickey) for (invalid user )?([^[:space:]]+) from ([0-9A-Fa-f:.]+) port ([0-9]+) ssh2` +
		`(: [^[:space:]]+ (?:SHA256|MD5):[^[:space:]]+)?$`)
	commonLog = regexp.MustCompile(`^([0-9A-Fa-f:.]+) [^[:space:]]+ [^[:space:]]+ \[([^\]\r\n]+)\] "([!#$%&'*+.^_\x60|~0-9A-Za-z-]+) (/[^[:space:]"]*) HTTP/[0-9]+\.[0-9]+" ([0-9]{3}) ([0-9]+|-)$`)
)

// MapEvent recognizes OpenSSH password and public-key sign-ins in traditional
// syslog and requests in Common Log Format. The ingest timestamp is authoritative.
func MapEvent(line string) (Event, bool) {
	if len(line) == 0 {
		return Event{}, false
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

func mapSSHSignIn(line string) (Event, bool) {
	m := sshSignIn.FindStringSubmatch(line)
	if m == nil || (m[3] == "password" && m[8] != "") {
		return Event{}, false
	}
	ip := NormalizeIP(m[6])
	if ip == "" {
		return Event{}, false
	}
	if _, err := time.Parse(time.Stamp, m[1]); err != nil {
		return Event{}, false
	}
	port, err := strconv.ParseUint(m[7], 10, 16)
	if err != nil || port == 0 {
		return Event{}, false
	}
	status := Failure
	if m[2] == "Accepted" {
		if m[4] != "" {
			return Event{}, false
		}
		status = Success
	}
	return Event{ClassUID: Authentication, SourceIP: ip, User: m[5], Status: status}, true
}

func mapCommonLog(line string) (Event, bool) {
	m := commonLog.FindStringSubmatch(line)
	if m == nil {
		return Event{}, false
	}
	ip := NormalizeIP(m[1])
	if ip == "" {
		return Event{}, false
	}
	if _, err := time.Parse("02/Jan/2006:15:04:05 -0700", m[2]); err != nil {
		return Event{}, false
	}
	code, err := strconv.Atoi(m[5])
	if err != nil || code < 100 || code > 599 {
		return Event{}, false
	}
	path, _, _ := strings.Cut(m[4], "?")
	return Event{ClassUID: HTTPActivity, SourceIP: ip, Method: m[3], Path: path, Code: code}, true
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
