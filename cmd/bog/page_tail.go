package main

import (
	"context"
	"io"
	"slices"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/store"
)

func (v *retainedView) scanPageTail(ctx context.Context, req httpapi.PageRequest, after *history.Position, work *store.QueryWork) (tailPrefix, error) {
	var tail tailPrefix
	var position *store.TailPosition
	if after != nil {
		p := store.TailPosition(*after)
		position = &p
	}
	ordered := v.tail.Ordered()
	q := req.Filter
	scan := v.tail.ScanLiteral
	if q.Contains == "" && req.Limit <= 16 && !req.Snapshot && req.Capture == "" {
		scan = v.tail.ScanRecentPage
	}
	err := scan(ctx, q.Start, q.End, q.Contains, position, work, func(ordinal uint64, row store.Row) error {
		candidate := checkpoint.BlockRow{Row: row, Ordinal: ordinal}
		if ordered {
			return tail.addOrdered(candidate, req.Limit)
		}
		tail.add(candidate, req.Limit)
		return nil
	})
	if err != nil && err != io.EOF {
		return tailPrefix{}, err
	}
	if !ordered {
		slices.SortFunc(tail.rows, compareRows)
	}
	return tail, nil
}
