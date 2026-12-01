package httpapi

import (
	"context"
	"errors"
	"log"
	"math"

	"bog/internal/store"
)

// scanProjectEvents borrows one authorized project's committed view. The
// caller owns shared query and project admission and supplies one work meter
// for the whole request. A successful return includes capture release.
func (h *projectHandler) scanProjectEvents(ctx context.Context, id string, req EventRequest, work *store.QueryWork, visit func(EventRow) error) (err error) {
	api := h.projects[id].API
	source, ok := api.captures.source.(EventSource)
	if !ok {
		return ErrEventIndexUnavailable
	}
	if availability, ok := source.(EventSourceAvailability); ok {
		if err := availability.EventAvailability(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !api.captures.startQuery() {
		return ErrQueryCapacityExhausted
	}
	defer api.captures.finishQuery()

	bounded, ok := source.(EventSourceScanBound)
	if !ok {
		return ErrQueryScanCapacityExhausted
	}
	req.ScanBytes = bounded.EventScanBytes(req)
	if req.ScanBytes == math.MaxUint64 {
		return ErrQueryScanCapacityExhausted
	}
	resources := h.timeline.resources.queries
	scan := queryReservation{budget: &resources.scan}
	if err := scan.grow(req.ScanBytes); err != nil {
		return err
	}
	defer scan.release()
	if err := resources.reserveSharedCapture(); err != nil {
		return err
	}
	defer resources.releaseSharedCapture()

	capture, err := source.OpenEvents(ctx, req, work)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := capture.Close(); closeErr != nil {
			log.Printf("release shared event capture for project %q: %v", id, closeErr)
			err = errors.Join(err, closeErr)
		}
	}()
	return capture.Scan(ctx, req, work, visit)
}
