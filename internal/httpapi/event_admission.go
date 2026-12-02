package httpapi

import (
	"context"
	"errors"
	"math"

	"bog/internal/store"
)

// eventAdmission holds the capture slot through source cleanup. The caller
// may release the scan bytes as soon as it has consumed the scan result.
type eventAdmission struct {
	scan        queryReservation
	releaseSlot func()
}

func (a *eventAdmission) release() {
	if a.releaseSlot != nil {
		a.releaseSlot()
	}
	a.scan.release()
}

func (a *eventAdmission) reserveScan(req *EventRequest, bound uint64) error {
	if bound == math.MaxUint64 {
		return ErrQueryScanCapacityExhausted
	}
	if err := a.scan.grow(bound); err != nil {
		return err
	}
	req.ScanBytes = bound
	return nil
}

func (a *eventAdmission) open(ctx context.Context, source EventSource, req *EventRequest, work *store.QueryWork,
	reserveSlot func() (func(), error),
) (EventCapture, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pinned, ok := source.(EventSourceScanReservation)
	if !ok {
		bounded, ok := source.(EventSourceScanBound)
		if !ok {
			return nil, ErrQueryScanCapacityExhausted
		}
		if err := a.reserveScan(req, bounded.EventScanBytes(*req)); err != nil {
			return nil, err
		}
	}
	releaseSlot, err := reserveSlot()
	if err != nil {
		return nil, err
	}
	a.releaseSlot = releaseSlot
	if !ok {
		return source.OpenEvents(ctx, *req, work)
	}

	reserved := false
	var reserveErr error
	capture, err := pinned.OpenEventsWithScanReservation(ctx, *req, work, func(bound uint64) error {
		if reserved {
			reserveErr = errPageSourceContract
		} else {
			reserved = true
			reserveErr = a.reserveScan(req, bound)
		}
		return reserveErr
	})
	if err != nil {
		return nil, err
	}
	if capture == nil {
		return nil, errPageSourceContract
	}
	if !reserved {
		reserveErr = errPageSourceContract
	}
	if err := errors.Join(reserveErr, ctx.Err()); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	return capture, nil
}
