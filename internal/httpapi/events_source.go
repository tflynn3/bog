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
// their raw rows. HTTP owns a successful capture until it calls Close.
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
	Limit      int    // A positive limit caps matches. Zero requests an exhaustive scan.
	ScanBytes  uint64 // Reserved by HTTP before OpenEvents.
}

type EventRow struct {
	Raw   store.Row
	Event ingest.OCSFEvent
}

type EventCapture interface {
	// Scan visits exact Filter matches within [Start, End) in timestamp and
	// append order, once per committed row including duplicates. A nil result
	// with Limit == 0 certifies exhaustion of this capture's matching rows.
	// Scan meters work with the supplied request budget and stops at the
	// first cancellation, scan error, visitor error or positive Limit.
	// A visitor borrows the row and projection for the duration of the call.
	Scan(context.Context, EventRequest, *store.QueryWork, func(EventRow) error) error
	Close() error
}
