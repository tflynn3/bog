package ingest

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/maphash"
	"net/netip"
	"strings"
	"time"
)

const (
	ProcessActivity = 1007
	AccountChange   = 3001

	LaunchProcess = 1
	CreateAccount = 1
	DeleteAccount = 6

	// AuditProjectionVersion versions the audit mapping and its posting keys.
	AuditProjectionVersion = "AUDIT003"
)

// OCSFEvent combines the existing SSH and HTTP fields with the audit fields.
// Empty strings and zero IDs represent fields absent from the projection.
type OCSFEvent struct {
	Event
	ActivityID  int
	ActorUID    string
	UserUID     string
	CommandLine string
}

// ProjectEvent derives an event from a raw line. The caller retains the
// original line and uses the ingest timestamp for ordering and delivery.
func ProjectEvent(line string) (OCSFEvent, bool) {
	return (*eventStamps)(nil).project(line)
}

func (s *eventStamps) project(line string) (OCSFEvent, bool) {
	if strings.HasPrefix(line, "type=") || strings.HasPrefix(line, "node=") {
		return projectAudit(line)
	}
	fields, ok := s.extract(line)
	return OCSFEvent{Event: fields.event}, ok
}

// NormalizeIP accepts a bare address and returns its canonical spelling, or
// the empty string for an invalid address. Zones are local interface names.
func NormalizeIP(value string) string {
	// A full IPv6 address with embedded dotted IPv4 takes at most 45 bytes.
	// Reject zones before ParseAddr can intern a zone name.
	if len(value) > 45 || strings.Contains(value, "%") {
		return ""
	}
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return ""
	}
	// ParseAddr rejects leading zeros and other noncanonical IPv4 forms.
	if addr.Is4() {
		return value
	}
	var buf [45]byte
	canonical := addr.AppendTo(buf[:0])
	if string(canonical) == value {
		return value
	}
	return string(canonical)
}

// OCSFFilter describes the exact predicates for a single event class.
type OCSFFilter struct {
	EventFilter
	SourceIP    string
	ActivityID  int
	ActorUID    string
	UserUID     string
	CommandLine string
}

func (f OCSFFilter) Matches(e OCSFEvent) bool {
	return f.EventFilter.Matches(e.Event) &&
		(f.SourceIP == "" || f.SourceIP == e.SourceIP) &&
		(f.ActivityID == 0 || f.ActivityID == e.ActivityID) &&
		(f.ActorUID == "" || f.ActorUID == e.ActorUID) &&
		(f.UserUID == "" || f.UserUID == e.UserUID) &&
		(f.CommandLine == "" || f.CommandLine == e.CommandLine)
}

// ExactFieldKey selects the stable user or command key for a compact retained
// seek. Status and the other predicates are verified on the resulting event.
func (f OCSFFilter) ExactFieldKey() (uint64, bool) {
	switch {
	case f.ClassUID == Authentication && f.User != "":
		return (EventFilter{ClassUID: Authentication, User: f.User}).IndexKey(), true
	case f.ClassUID == ProcessActivity && f.CommandLine != "":
		return eventKey(ProcessActivity, 0, sha256.Sum256([]byte(f.CommandLine))), true
	default:
		return 0, false
	}
}

func (f OCSFFilter) IndexKey() uint64 {
	if f.SourceIP != "" {
		return sourceIPKey(f.ClassUID, f.SourceIP)
	}
	if f.ClassUID == ProcessActivity && f.CommandLine != "" {
		key, _ := f.ExactFieldKey()
		return key
	}
	switch f.ClassUID {
	case ProcessActivity, AccountChange:
		return (EventFilter{ClassUID: f.ClassUID}).IndexKey()
	default:
		return f.EventFilter.IndexKey()
	}
}

// TailIndexKey selects candidates in the process-private WAL index.
func (f OCSFFilter) TailIndexKey() uint64 {
	if f.SourceIP != "" {
		return sourceIPKey(f.ClassUID, f.SourceIP)
	}
	if f.ClassUID == ProcessActivity && f.CommandLine != "" {
		return tailEventTextKey(processClassKey, maphash.String(tailEventTextSeed, f.CommandLine))
	}
	switch f.ClassUID {
	case ProcessActivity, AccountChange:
		return (EventFilter{ClassUID: f.ClassUID}).tailIndexKey()
	default:
		return f.EventFilter.tailIndexKey()
	}
}

// IPv4 keys preserve address order for compact deltas. IPv6 hashes use a
// distinct range. Exact filtering verifies any hash collisions.
func sourceIPKey(class int, ip string) uint64 {
	if addr, err := netip.ParseAddr(ip); err == nil && addr.Is4() {
		octets := addr.As4()
		return SourceIPKeyBit | uint64(class)<<32 | uint64(binary.BigEndian.Uint32(octets[:]))
	}
	var input [47]byte
	binary.LittleEndian.PutUint16(input[:], uint16(class))
	n := copy(input[2:], ip)
	sum := sha256.Sum256(input[:2+n])
	return SourceIPKeyBit | (1 << 62) | binary.LittleEndian.Uint64(sum[:])&(1<<62-1)
}

// AppendPostings includes the existing no-IP combinations and one address
// posting for events with an IP. The command applies all predicates on read.
func (e OCSFEvent) AppendPostings(dst []Posting, ts time.Time, ordinal uint64, offset, aux, check uint32) []Posting {
	var addressKey uint64
	if e.SourceIP != "" {
		addressKey = sourceIPKey(e.ClassUID, e.SourceIP)
	}
	p := Posting{Ordinal: ordinal, Seconds: ts.Unix(), Nanos: uint32(ts.Nanosecond()), Offset: offset, Aux: aux, Check: check}
	return appendPostingKeys(dst, p, e.PostingKeys(nil), addressKey)
}

// AppendTailPostings adds the same candidate combinations as AppendPostings,
// using keys private to the live WAL. Exact predicates still verify each hit.
func (e OCSFEvent) AppendTailPostings(dst []Posting, ts time.Time, ordinal uint64, offset, aux, check uint32) []Posting {
	event := e.Event
	switch e.ClassUID {
	case ProcessActivity, AccountChange:
		event = Event{ClassUID: e.ClassUID}
	}
	var addressKey uint64
	if e.SourceIP != "" {
		addressKey = sourceIPKey(e.ClassUID, e.SourceIP)
	}
	p := Posting{Ordinal: ordinal, Seconds: ts.Unix(), Nanos: uint32(ts.Nanosecond()), Offset: offset, Aux: aux, Check: check}
	dst = appendPostingKeys(dst, p, event.tailIndexKeys(), addressKey)
	if e.ClassUID == ProcessActivity && e.CommandLine != "" {
		if key := tailEventTextKey(processClassKey, maphash.String(tailEventTextSeed, e.CommandLine)); key != processClassKey {
			p.Key = key
			dst = append(dst, p)
		}
	}
	return dst
}
