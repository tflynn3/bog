//go:build linux

package main

import (
	"context"
	"errors"
	"math/bits"
	"slices"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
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

// requestSearchCapture pairs the verified retained generation with the durable
// WAL prefix selected by the same publication. Both sources apply the same exact
// predicate to original rows in [Start, End). Indexes only cover their own
// captured frames or segments; incomplete coverage requires scanning raw rows.
// The combined prefix is ordered by timestamp and global append ordinal. A
// candidate may be skipped only if it cannot precede the worst retained result.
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
	c.owner.signalPinRelease()
	if original := c.view.original; original != nil {
		original.s.signalPinRelease()
	}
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
	phases := httpapi.RequestSearchPhasesFromContext(ctx)
	var tailTiming wal.RequestScanTiming
	var historyTiming history.RequestScanTiming
	if phases != nil {
		defer func() {
			phases.WALUncovered += tailTiming.Uncovered
			phases.WALRead += tailTiming.Read
			phases.WALDecode += tailTiming.Decode
			phases.RetainedUncovered += historyTiming.Uncovered
			phases.RetainedDecode += historyTiming.Decode
		}()
	}
	var prefix tailPrefix
	mergeWork := uint64(2*bits.Len(uint(req.Limit)) + 1)
	for _, v := range []*retainedView{c.view.original, c.view} {
		if v == nil {
			continue
		}
		canWin := func(ts time.Time, ordinal uint64) bool {
			ordinal += v.offset
			if len(prefix.rows) == req.Limit {
				if req.Limit > 1 {
					prefix.ensureHeap()
				}
				last := prefix.rows[0]
				ordered := ts.Compare(last.Row.TS)
				return ordered < 0 || ordered == 0 && ordinal < last.Ordinal
			}
			if prefix.more {
				ordered := ts.Compare(prefix.excluded.Time)
				return ordered < 0 || ordered == 0 && ordinal < prefix.excluded.Ordinal
			}
			return true
		}
		add := func(ordinal uint64, row store.Row) error {
			if err := work.Charge(mergeWork); err != nil {
				return err
			}
			candidate := checkpoint.BlockRow{Ordinal: v.offset + ordinal, Row: row}
			if req.Limit == 1 {
				// Both sources check the current boundary before visiting.
				if len(prefix.rows) == 0 {
					prefix.rows = append(prefix.rows, candidate)
				} else {
					prefix.rows[0] = candidate
				}
			} else {
				prefix.addBounded(candidate, req.Limit, responseBytes)
			}
			return nil
		}
		tailOpts := wal.RequestScanOptions{CanWin: canWin}
		historyOpts := history.RequestScanOptions{CanWin: canWin}
		if phases != nil {
			tailOpts.Timing, historyOpts.Timing = &tailTiming, &historyTiming
		}
		scanHistory := func(start, end time.Time) error {
			return v.reader.ScanRequests(ctx, start, end, req.Filter, key, work, historyOpts, add)
		}
		historyStart := req.Start
		if req.Limit == 1 && v.reader.Generation().Boundary.NextOrdinal != 0 {
			tailOpts.BeforeFirstIndexedRead = func(ts time.Time) error {
				// At equal timestamps the checkpoint precedes the tail in
				// append order. Give this part of history the first chance
				// to establish the cutoff, without opening a WAL row.
				historyStart = ts.Add(time.Nanosecond)
				return scanHistory(req.Start, historyStart)
			}
		}
		if err := v.tail.ScanRequests(ctx, req.Start, req.End, req.Filter, key, work, tailOpts, add); err != nil {
			return err
		}
		// A candidate hash collision or an unordered tail can leave this
		// part of history in contention. Scan only the unvisited range.
		if historyStart.Before(req.End) && canWin(historyStart, 0) {
			if err := scanHistory(historyStart, req.End); err != nil {
				return err
			}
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
