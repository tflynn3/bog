package httpapi

import (
	"context"
	"errors"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

var ErrEventIndexUnavailable = errors.New("event index unavailable")

// EventSource supplies a single pinned view of committed event postings and
// their raw rows. HTTP owns a successful capture through response delivery.
type EventSource interface {
	OpenEvents(context.Context, EventRequest, *store.QueryWork) (EventCapture, error)
}

// EventSourceAvailability lets a source report availability before HTTP
// reserves scan or capture resources. The check does no I/O or acquisition.
type EventSourceAvailability interface {
	EventAvailability() error
}

// EventSourceScanBound describes the peak source and encoding scratch for a
// request without taking a pin or doing I/O. OpenEvents checks the reservation
// again against the pinned view before Scan allocates that scratch.
type EventSourceScanBound interface {
	EventScanBytes(EventRequest) uint64
}

type EventRequest struct {
	Start, End time.Time
	Filter     ingest.OCSFFilter
	Limit      int
	ScanBytes  uint64 // Reserved by HTTP before OpenEvents.
}

type EventRow struct {
	Raw   store.Row
	Event ingest.OCSFEvent
}

type EventCapture interface {
	// Scan visits at most Limit exact matches in timestamp and append order.
	// Any visitor error stops the scan and is returned to the caller.
	Scan(context.Context, EventRequest, *store.QueryWork, func(EventRow) error) error
	Close() error
}
