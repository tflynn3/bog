package httpapi

import (
	"context"
	"errors"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

var ErrEventIndexUnavailable = errors.New("event index unavailable")

// EventSource supplies a single pinned view of committed events. HTTP owns a
// successful capture until it calls Close.
type EventSource interface {
	OpenEvents(context.Context, EventRequest, *store.QueryWork) (EventCapture, error)
}

// EventSourceAvailability lets a source report availability before HTTP
// reserves scan or capture resources. The check does no I/O or acquisition.
type EventSourceAvailability interface {
	EventAvailability() error
}

// EventSourceScanBound describes the peak source and encoding scratch for a
// request across supported scan methods, without taking a pin or doing I/O.
// OpenEvents checks the reservation again against the pinned view.
type EventSourceScanBound interface {
	EventScanBytes(EventRequest) uint64
}

// EventSourceScanReservation optionally admits a scan against its pinned view.
// HTTP holds a capture slot before calling OpenEventsWithScanReservation. The
// source pins the view, then synchronously calls reserve once with the full
// bound (including encoding scratch) before starting any candidate work.
// The source releases its view on failure, including reservation refusal or
// cancellation. A successful return transfers capture ownership to HTTP.
type EventSourceScanReservation interface {
	OpenEventsWithScanReservation(context.Context, EventRequest, *store.QueryWork, func(uint64) error) (EventCapture, error)
}

type EventRequest struct {
	Start, End time.Time
	Filter     ingest.OCSFFilter
	Limit      int    // A positive limit caps matches. Zero requests an exhaustive scan.
	ScanBytes  uint64 // Bound reserved by HTTP, supplied to Scan and to legacy OpenEvents.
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

// ProjectedEventCapture optionally serves consumers that only need the ingest
// timestamp and typed OCSF fields. ScanProjected exhaustively visits exact
// Filter matches in [Start, End) under the capture's active mapping. It
// ignores Limit and makes no ordering guarantee. Each matching committed
// row is visited once, including identical appends. The visitor borrows the
// values for one call. The scan charges the supplied request budget and
// stops on cancellation, scan failure, or a visitor error.
type ProjectedEventCapture interface {
	EventCapture
	ScanProjected(context.Context, EventRequest, *store.QueryWork, func(time.Time, ingest.OCSFEvent) error) error
}
