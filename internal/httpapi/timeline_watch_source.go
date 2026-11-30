package httpapi

import (
	"context"
	"time"

	"bog/internal/store"
)

// TimelineWatchSource optionally supplies views of the committed append log.
// Open pins the ordered history and its matching committed WAL suffix together.
type TimelineWatchSource interface {
	OpenTimelineWatch(context.Context, *store.QueryWork) (TimelineWatchCapture, error)
}

type TimelineWatchPosition struct {
	Time    time.Time
	Ordinal uint64
}

func (p TimelineWatchPosition) Compare(other TimelineWatchPosition) int {
	if order := p.Time.Compare(other.Time); order != 0 {
		return order
	}
	if p.Ordinal < other.Ordinal {
		return -1
	}
	if p.Ordinal > other.Ordinal {
		return 1
	}
	return 0
}

type TimelineWatchRow struct {
	Position TimelineWatchPosition
	Line     string
}

type TimelineWatchNeighbors struct {
	Previous, Next       TimelineWatchRow
	HasPrevious, HasNext bool
}

// TimelineWatchCapture remains pinned through one admitted request. Continuations
// use append ordinals, which survive cutover to a new storage generation.
type TimelineWatchCapture interface {
	NextOrdinal() uint64
	ScanBytes(baseline bool) uint64
	// Baseline visits the pinned range in timeline order.
	Baseline(context.Context, PageFilter, *store.QueryWork, func(TimelineWatchRow) error) error
	// Delta visits the in-range rows in [from, min(from+limit, through)).
	// Visits may be in any order. Lines may be borrowed until the next visit.
	Delta(ctx context.Context, filter PageFilter, from, through, limit uint64, work *store.QueryWork, visit func(TimelineWatchRow) error) (uint64, error)
	// Neighbors finds the immediate unfiltered neighbors below the exclusive
	// ordinal boundary, including rows with the same timestamp as the anchor.
	Neighbors(context.Context, PageFilter, uint64, TimelineWatchPosition, *store.QueryWork) (TimelineWatchNeighbors, error)
	Close() error
}
