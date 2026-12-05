package main

import (
	"context"
	"errors"
	"runtime/trace"
	"slices"
	"strconv"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func (s *retained) Page(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	if !req.Snapshot && req.Capture == "" {
		return s.pageWithNewCapture(ctx, req, work, s.pinRawPage)
	}
	return s.pageWithPin(ctx, req, work, s.pinLocked)
}

// pageWithPin runs the fresh pin function under s.mu for snapshot and paired
// volume captures.
func (s *retained) pageWithPin(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork, pin func(context.Context) (*retainedView, error)) (httpapi.PageResult, error) {
	return s.pageWithNewCapture(ctx, req, work, func(ctx context.Context) (*retainedView, error) {
		s.lockPagePins(ctx)
		defer s.mu.Unlock()
		return pin(ctx)
	})
}

func (s *retained) lockPagePins(ctx context.Context) {
	wait := trace.StartRegion(ctx, "query.pin-lock-wait")
	s.mu.Lock()
	wait.End()
}

func (s *retained) pageWithNewCapture(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork, pin func(context.Context) (*retainedView, error)) (result httpapi.PageResult, err error) {
	if err := work.Charge(1); err != nil {
		return result, err
	}
	after, err := parsePagePosition(req.After)
	if err != nil {
		return result, err
	}
	s.wal.ObserveRawQuery()
	region := trace.StartRegion(ctx, "query.pin")
	var v *retainedView
	if req.Capture == "" {
		v, err = pin(ctx)
	} else {
		s.lockPagePins(ctx)
		v = s.views[req.Capture]
		if v == nil || v.released {
			err = httpapi.ErrCaptureExpired
		} else {
			v.refs++
		}
		s.mu.Unlock()
	}
	region.End()
	if err != nil {
		if errors.Is(err, checkpoint.ErrExhausted) {
			err = errors.Join(httpapi.ErrQueryCaptureCapacityExhausted, err)
		}
		return result, err
	}
	if req.Capture != "" {
		defer func() { err = errors.Join(err, s.donePage(v)) }()
	} else {
		defer func() {
			if result.Capture == "" {
				err = errors.Join(err, v.close())
				s.signalPinRelease()
			}
		}()
	}
	if req.Limit < 1 || req.Limit > 1000 {
		return result, errors.New("invalid retained page limit")
	}
	// The view may have advanced since HTTP computed the reservation. Check
	// the pinned view before allocating any frame, merge or result backing.
	if req.ScanBytes != 0 || req.GrowScan != nil {
		region := trace.StartRegion(ctx, "query.pinned-scan-bound")
		need := v.pageScanBound(req)
		region.End()
		if need > req.ScanBytes {
			if req.GrowScan == nil {
				return result, httpapi.ErrQueryScanCapacityExhausted
			}
			if err := req.GrowScan(need); err != nil {
				return result, err
			}
		}
	}
	result, err = v.page(ctx, req, after, work)
	if err != nil || req.Capture != "" {
		return result, err
	}
	s.mu.Lock()
	s.nextID++
	v.id = strconv.FormatUint(s.nextID, 10)
	s.views[v.id] = v
	s.mu.Unlock()
	result.Capture = v.id
	return result, nil
}

func (v *retainedView) page(ctx context.Context, req httpapi.PageRequest, after *history.Position, work *store.QueryWork) (httpapi.PageResult, error) {
	if v.original != nil {
		return v.mergedPage(ctx, req, after, work)
	}
	var cache *rawLiteralCache
	if !req.Snapshot && req.Capture == "" && after == nil && v.s != nil {
		cache = &v.s.rawLiterals
	}
	// A wire-frame probe only pays when a whole frame can fit. Tiny
	// windows normally return a row or two through the verified scan.
	if req.Limit >= 16 && req.EncodedBytes >= 64<<10 && req.Capture == "" && after == nil && !req.Snapshot && req.Filter.Contains == "" {
		frameBytes, _ := v.tail.ScanBoundsInRange(req.Filter.Start, req.Filter.End)
		if frameBytes >= 64<<10 && work.CanCharge(4*uint64(frameBytes)+64<<10) {
			region := trace.StartRegion(ctx, "query.tail-wire")
			result, err := v.encodedPage(ctx, req, work)
			region.End()
			if result.Encoded != nil || err != nil {
				return result, err
			}
		}
	}
	return v.localPageWithCache(ctx, req, after, work, cache)
}

func (v *retainedView) encodedPage(ctx context.Context, req httpapi.PageRequest, work *store.QueryWork) (httpapi.PageResult, error) {
	start, end := req.Filter.Start, req.Filter.End
	frame, err := v.tail.ReadWholeFrame(ctx, start, end, req.Limit, req.EncodedBytes, work, func() (bool, error) {
		overlap, err := v.reader.OverlapsTime(start, end, work)
		return !overlap, err
	})
	wire := frame.Payload()
	if wire == nil || err != nil {
		return httpapi.PageResult{}, err
	}
	encoded, ok, err := store.CompactQueryWire(wire, frame.Rows, work)
	if !ok || err != nil {
		frame.Release()
		return httpapi.PageResult{}, err
	}
	v.wire = frame
	return httpapi.PageResult{Encoded: encoded, EncodedCount: frame.Rows}, nil
}

func (v *retainedView) localPage(ctx context.Context, req httpapi.PageRequest, after *history.Position, work *store.QueryWork) (httpapi.PageResult, error) {
	return v.localPageWithCache(ctx, req, after, work, nil)
}

func (v *retainedView) localPageWithCache(ctx context.Context, req httpapi.PageRequest, after *history.Position, work *store.QueryWork, cache *rawLiteralCache) (httpapi.PageResult, error) {
	q := req.Filter
	if !q.Start.Before(q.End) {
		return httpapi.PageResult{}, nil
	}
	region := trace.StartRegion(ctx, "query.tail-scan")
	var tail tailPrefix
	var err error
	// A disjoint captured suffix needs no additional WAL read lease. A
	// racing append cannot change these bounds or the query's snapshot.
	if frame, _ := v.tail.ScanBoundsInRange(q.Start, q.End); frame != 0 {
		if req.Snapshot && q.Contains == "" && !v.tail.Ordered() {
			tail, err = v.scanUnfilteredSnapshotTail(ctx, req, after, work)
		} else {
			tail, err = v.scanPageTail(ctx, req, after, work)
		}
	}
	region.End()
	if err != nil {
		return httpapi.PageResult{}, err
	}
	query := history.Query{Start: q.Start, End: q.End, Contains: q.Contains, After: after}
	return mergeLocalPage(req.Limit, req.LastPositionOnly, tail, work, func(visit func(checkpoint.BlockRow) error) error {
		defer trace.StartRegion(ctx, "query.history-scan").End()
		if cache != nil && len(tail.rows) != 0 && v.point.NextOrdinal == 0 {
			// The pinned generation covers no rows. The tail alone
			// answers this request and no retained cache fill is needed.
			return work.Charge()
		}
		return v.scanPageHistory(ctx, query, visit, work, cache)
	})
}

func (v *retainedView) scanUnfilteredSnapshotTail(ctx context.Context, req httpapi.PageRequest, after *history.Position, work *store.QueryWork) (tailPrefix, error) {
	var tail tailPrefix
	err := v.tail.ScanUnfilteredPrefix(ctx, req.Filter.Start, req.Filter.End, (*store.TailPosition)(after), work,
		func() (store.TailPosition, bool) {
			return store.TailPosition(tail.excluded), tail.more
		},
		func(ordinal uint64, row store.Row) error {
			tail.add(checkpoint.BlockRow{Row: row, Ordinal: ordinal}, req.Limit)
			return nil
		})
	if err != nil {
		return tailPrefix{}, err
	}
	slices.SortFunc(tail.rows, compareRows)
	return tail, nil
}
