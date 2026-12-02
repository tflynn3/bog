//go:build linux

package main

import (
	"context"
	"errors"
	"math/bits"
	"slices"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

func (s *retained) OpenRequestSearch(ctx context.Context) (httpapi.RequestSearchCapture, error) {
	return openRequestSearch(ctx, s.pin, s)
}

func (s *volumeSource) OpenRequestSearch(ctx context.Context) (httpapi.RequestSearchCapture, error) {
	return openRequestSearch(ctx, s.pin, s.active)
}

type requestSearchCapture struct {
	view  *retainedView
	owner *retained
}

func openRequestSearch(ctx context.Context, pin func(context.Context) (*retainedView, error), owner *retained) (httpapi.RequestSearchCapture, error) {
	view, err := pin(ctx)
	if errors.Is(err, checkpoint.ErrExhausted) {
		return nil, errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
	}
	if err != nil {
		return nil, err
	}
	return &requestSearchCapture{view, owner}, nil
}

func (c *requestSearchCapture) Close() error {
	err := c.view.close()
	c.owner.signalMaintenance()
	return err
}

func (c *requestSearchCapture) ScanBytes(req httpapi.RequestSearch, responseBytes int) uint64 {
	if !req.Start.Before(req.End) {
		return 0
	}
	var scratch uint64
	var lineBytes int
	for _, v := range []*retainedView{c.view.original, c.view} {
		if v == nil {
			continue
		}
		frame, line := v.tail.ScanBounds()
		g := v.reader.Generation()
		line = max(line, g.MaxLineBytes)
		lineBytes = max(lineBytes, line)
		// One WAL decoder or retained restart is live at a time. Include
		// frame growth, URL decoding, and one reconstructed candidate.
		scratch = max(scratch, (1<<20)+uint64(frame)*8+uint64(line)*4+g.RestartBytes)
	}
	// The same bounded heap receives rows from both members.
	return scratch + min(uint64(responseBytes)+uint64(lineBytes), uint64(req.Limit)*uint64(lineBytes)) + uint64(req.Limit)*256
}

func (c *requestSearchCapture) Scan(ctx context.Context, req httpapi.RequestSearch, responseBytes int,
	work *store.QueryWork, visit func(store.Row) error,
) error {
	if !req.Start.Before(req.End) {
		return work.Charge()
	}
	if err := work.Charge(uint64(len(req.Filter.Service)), uint64(len(req.Filter.RequestID))); err != nil {
		return err
	}
	key := req.Filter.Key()
	var prefix tailPrefix
	mergeWork := uint64(2*bits.Len(uint(req.Limit)) + 1)
	for _, v := range []*retainedView{c.view.original, c.view} {
		if v == nil {
			continue
		}
		add := func(ordinal uint64, row store.Row) error {
			if err := work.Charge(mergeWork); err != nil {
				return err
			}
			prefix.addBounded(checkpoint.BlockRow{Ordinal: v.offset + ordinal, Row: row}, req.Limit, responseBytes)
			return nil
		}
		if err := v.scanRequestTail(req, key, work, add); err != nil {
			return err
		}
		end := req.End
		if len(prefix.rows) == req.Limit {
			// Keep timestamp ties eligible so lower append ordinals can
			// still displace the last result.
			if next := prefix.rows[0].Row.TS.Add(time.Nanosecond); next.Before(end) {
				end = next
			}
		}
		if err := v.reader.ScanRequests(ctx, req.Start, end, req.Filter, key, work, add); err != nil {
			return err
		}
	}
	if err := work.Charge(uint64(len(prefix.rows)) * mergeWork); err != nil {
		return err
	}
	slices.SortFunc(prefix.rows, compareRows)
	for _, row := range prefix.rows {
		if err := visit(row.Row); err != nil {
			return err
		}
	}
	return nil
}

func (v *retainedView) scanRequestTail(req httpapi.RequestSearch, key uint64, work *store.QueryWork,
	visit func(uint64, store.Row) error,
) error {
	if err := work.Charge(v.tail.SeekWork()); err != nil {
		return err
	}
	return v.tail.Scan(req.Start, req.End, func(frame wal.Frame) (bool, error) {
		if err := work.Charge(1); err != nil {
			return false, err
		}
		if frame.MaxTime.Before(req.Start) || !frame.MinTime.Before(req.End) || !frame.MayContainRequest(key) {
			return false, nil
		}
		return true, work.Charge(uint64(frame.End-frame.Start)/16, frame.NextOrdinal-frame.FirstOrdinal)
	}, func(ordinal uint64, row store.Row) error {
		if row.TS.Before(req.Start) || !row.TS.Before(req.End) {
			return nil
		}
		if err := work.Charge(uint64(len(row.Line))); err != nil {
			return err
		}
		if req.Filter.Matches(row.Line) {
			return visit(ordinal, row)
		}
		return nil
	})
}
