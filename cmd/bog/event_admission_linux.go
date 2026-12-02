//go:build linux

package main

import (
	"context"
	"errors"
	"math"

	"bog/internal/httpapi"
	"bog/internal/store"
)

var (
	_ httpapi.EventSourceScanReservation = (*retained)(nil)
	_ httpapi.EventSourceScanReservation = (*volumeSource)(nil)
	_ httpapi.EventSourceScanReservation = (*patternRuntime)(nil)
)

func (s *retained) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	return openEventsWithScanReservation(ctx, req, work, reserve, s.EventAvailability, s.pin, s)
}

func (s *volumeSource) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	return openEventsWithScanReservation(ctx, req, work, reserve, s.EventAvailability, s.pin, s.active)
}

// Both serving modes pass the storage source through the pattern runtime.
func (p *patternRuntime) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	source, ok := p.servingSearchSource.(httpapi.EventSourceScanReservation)
	if !ok {
		return nil, httpapi.ErrQueryScanCapacityExhausted
	}
	return source.OpenEventsWithScanReservation(ctx, req, work, reserve)
}

func openEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error,
	available func() error, pin func(context.Context) (*retainedView, error), owner *retained,
) (httpapi.EventCapture, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Open the view without a preflight limit. No scan work is allowed until
	// HTTP has charged the full bound of this exact view.
	req.ScanBytes = math.MaxUint64
	capture, err := openRetainedEvents(ctx, req, work, available, pin, owner)
	if err != nil {
		return nil, err
	}
	pinned, ok := capture.(*eventCapture)
	if !ok {
		return nil, errors.Join(errors.New("unexpected retained event capture"), capture.Close())
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	if err := reserve(pinned.view.eventScanBytes()); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	return capture, nil
}
