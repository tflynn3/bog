package history

import (
	"context"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

const (
	searchRangeBytes            = 64 << 10
	generationSearchBitmapLimit = 4 << 20
)

// A range covers complete lines from its start to the next range's start
// (or the end of the segment). Positions come from the verified block walk.
type searchRange struct {
	seekPoint
	filter store.ByteGramFilter
}

type searchRangeBuilder struct {
	ranges []searchRange
	target int
	bytes  int
}

func newSearchRangeBuilder(info checkpoint.BlockInfo, limit int) searchRangeBuilder {
	if limit == 0 || info.DecodedSize <= searchRangeBytes {
		return searchRangeBuilder{}
	}
	limit = min(limit, info.Rows)
	target := max(searchRangeBytes, (info.DecodedSize+limit-1)/limit)
	return searchRangeBuilder{
		ranges: make([]searchRange, 0, (info.DecodedSize+target-1)/target),
		target: target,
	}
}

func (b *searchRangeBuilder) add(key Position, pos checkpoint.BlockPosition, line []byte) {
	if b.target == 0 {
		return
	}
	// Build new dictionary ranges only at restart boundaries so a jump
	// can avoid inflating all the skipped restarts.
	_, skip := pos.Coordinates()
	if len(b.ranges) == 0 || (skip == 0 && b.bytes >= b.target && len(b.ranges) < cap(b.ranges)) {
		b.ranges = b.ranges[:len(b.ranges)+1]
		b.ranges[len(b.ranges)-1].seekPoint = seekPoint{key: key, position: pos}
		b.bytes = 0
	}
	b.ranges[len(b.ranges)-1].filter.AddLine(line)
	b.bytes += len(line)
}

// selectRange tests ranges before the decoder reads a header or a dictionary
// restart. When the initial seek is inside a possible range it keeps that seek.
func (c *cursor) selectRange(ctx context.Context, end time.Time, probes []uint64, work *store.QueryWork) (bool, error) {
	ranges := c.source.seg.search
	i := c.nextRange
	var candidate *searchRange
	for ; i < len(ranges); i++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
		r := &ranges[i]
		if !r.key.Time.Before(end) {
			break
		}
		if r.filter.MayContain(probes) {
			candidate = r
			break
		}
		if err := work.Charge(1); err != nil {
			return false, err
		}
	}
	if i != c.nextRange {
		// A negative summary may eliminate every read from this segment.
		// Check its captured identity even when the decoder has no more I/O.
		if err := c.source.seg.checkIdentity(c.source.dir); err != nil {
			return false, err
		}
		if candidate != nil {
			c.decoder = c.source.seg.block.Cursor(&c.source, candidate.position)
		}
	}
	c.nextRange = i + 1
	return candidate != nil, nil
}
