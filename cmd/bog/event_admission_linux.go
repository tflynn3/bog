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
	// Admit the requested scan against the immutable sizes in the same
	// generation and WAL suffix that it will read. Limited scans reserve
	// one serial workspace and space per match for its locator and any
	// retained short values.
	capture, err := pinEventCapture(ctx, work, available, pin, owner)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	region := trace.StartRegion(ctx, "events scan reservation")
	err = reserve(eventScanBytes(req, capture.view.eventScanScratch(req)))
	region.End()
	if err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, capture.Close())
	}
	return capture, nil
}
