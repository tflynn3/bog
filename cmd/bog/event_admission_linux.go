//go:build linux

package main

import (
	"context"
	"errors"
	"runtime/trace"

	"bog/internal/httpapi"
	"bog/internal/store"
)

var (
	_ httpapi.EventSourceScanReservation = (*retained)(nil)
	_ httpapi.EventSourceScanReservation = (*volumeSource)(nil)
	_ httpapi.EventSourceScanReservation = (*patternRuntime)(nil)
)

func (s *retained) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	return openEventsWithScanReservation(ctx, work, reserve, s.EventAvailability, s.pin, s)
}

func (s *volumeSource) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	return openEventsWithScanReservation(ctx, work, reserve, s.EventAvailability, s.pin, s.active)
}

// Both serving modes pass the storage source through the pattern runtime.
func (p *patternRuntime) OpenEventsWithScanReservation(ctx context.Context, req httpapi.EventRequest, work *store.QueryWork, reserve func(uint64) error) (httpapi.EventCapture, error) {
	source, ok := p.servingSearchSource.(httpapi.EventSourceScanReservation)
	if !ok {
		return nil, httpapi.ErrQueryScanCapacityExhausted
	}
	return source.OpenEventsWithScanReservation(ctx, req, work, reserve)
}

func openEventsWithScanReservation(ctx context.Context, work *store.QueryWork, reserve func(uint64) error,
	available func() error, pin func(context.Context) (*retainedView, error), owner *retained,
) (httpapi.EventCapture, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Compute the scan bound once from the exact pinned view.
	capture, err := pinEventCapture(ctx, work, available, pin, owner)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	region := trace.StartRegion(ctx, "events scan reservation")
	err = reserve(capture.view.eventScanBytes())
	region.End()
	if err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	return capture, nil
}
