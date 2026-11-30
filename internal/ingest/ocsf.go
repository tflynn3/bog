package ingest

import (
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
	AuditProjectionVersion = "AUDIT002"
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
	if strings.HasPrefix(line, "type=") || strings.HasPrefix(line, "node=") {
		return projectAudit(line)
	}
	event, ok := MapEvent(line)
	return OCSFEvent{Event: event}, ok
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
	return addr.String()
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

func (f OCSFFilter) IndexKey() uint64 {
	switch f.ClassUID {
	case ProcessActivity, AccountChange:
		return (EventFilter{ClassUID: f.ClassUID}).IndexKey()
	default:
		return f.EventFilter.IndexKey()
	}
}

// AppendPostings uses the legacy key combinations for SSH and HTTP, and one
// class posting per audit event. The command applies all predicates on read.
func (e OCSFEvent) AppendPostings(dst []Posting, ts time.Time, ordinal uint64, offset, aux, check uint32) []Posting {
	event := e.Event
	switch e.ClassUID {
	case ProcessActivity, AccountChange:
		event = Event{ClassUID: e.ClassUID}
	}
	return AppendPostings(dst, event, ts, ordinal, offset, aux, check)
}
