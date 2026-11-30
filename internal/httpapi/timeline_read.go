package httpapi

import (
	"context"
	"slices"
	"strings"

	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	timelineMatchLimit        = 100
	timelineRowOverhead       = 1024
	timelineStringHeaderBytes = 16 // Two words per string on 64-bit targets.
)

type timelineRow struct {
	PageRow
	IDs                  map[string][]string
	Event                ingest.OCSFEvent
	Previous, Next       string
	HasPrevious, HasNext bool
	reservedBytes        uint64
}

func timelineProjectionBound(line string) uint64 {
	// Cover the owned line, decoded values and audit decode scratch, plus the
	// row and identifier map. Field charges cover growing identifier slices.
	bound := timelineRowOverhead + 4*uint64(len(line))
	for range strings.FieldsSeq(line) {
		bound += 4 * timelineStringHeaderBytes
	}
	// ParseQuery can build a map entry and value slice per parameter, even
	// when the only retained values are request IDs. Count before decoding.
	if start := strings.IndexByte(line, '?'); start >= 0 {
		if end := strings.LastIndex(line, " HTTP/"); end > start {
			bound += 256 * uint64(1+strings.Count(line[start+1:end], "&"))
		}
	}
	return bound
}

// Keep the capture pinned while the caller prepares and delivers the view.
func (a *API) withTimelinePages(ctx context.Context, view timelineView, filter PageFilter, work *store.QueryWork, memory *queryReservation, use func(timelineView) error) error {
	slot, err := a.captures.reserve(a.initResources().captures)
	if err != nil {
		return err
	}
	defer a.captures.done(slot, true)
	view.Rows, view.Omitted, err = a.readTimeline(ctx, filter, view.Key, view.Value, work, slot, memory)
	if err != nil {
		return err
	}
	return use(view)
}

func (a *API) readTimeline(ctx context.Context, filter PageFilter, key, value string, work *store.QueryWork, slot *queryCapture, memory *queryReservation) ([]timelineRow, bool, error) {
	req := PageRequest{Filter: filter, Limit: 128, Snapshot: true}
	var results []timelineRow
	var previous string
	previousMemory := queryReservation{budget: memory.budget}
	defer previousMemory.release()
	anchorMemory := queryReservation{budget: memory.budget}
	defer anchorMemory.release()
	first := 0
	hasPrevious, omitted := false, false
	for {
		more := false
		err := a.withPage(ctx, req, work, func(page PageResult) error {
			if req.Capture == "" {
				slot.sourceID = page.Capture
				if !validOpaque(slot.sourceID) {
					return errPageSourceContract
				}
				slot.sourceID = strings.Clone(slot.sourceID)
				req.Capture = slot.sourceID
			}
			if err := checkSnapshotScan(page, req, work); err != nil {
				return err
			}
			for _, row := range page.Rows {
				lineBytes := uint64(len(row.Row.Line))
				if err := work.Charge(queryDeliveryWork(len(row.Row.Line))); err != nil {
					return err
				}
				if len(results) > 0 {
					last := &results[(first+len(results)-1)%timelineMatchLimit]
					if !last.HasNext {
						if err := memory.grow(lineBytes); err != nil {
							return err
						}
						last.Next = strings.Clone(row.Row.Line)
						last.HasNext = true
						last.reservedBytes += lineBytes
					}
				}
				projectionBytes := timelineProjectionBound(row.Row.Line)
				if err := memory.grow(projectionBytes); err != nil {
					return err
				}
				// Fields in the retained projection may reference the input line.
				line := strings.Clone(row.Row.Line)
				ids, event := ingest.MatchTimeline(line, key, value)
				if ids != nil {
					contextBytes := uint64(len(previous) + len(row.Position))
					if err := memory.grow(contextBytes); err != nil {
						return err
					}
					// Keep the line, ID slices, and at most one line of decoded values.
					retainedBytes := timelineRowOverhead + 2*lineBytes
					for _, values := range ids {
						retainedBytes += uint64(cap(values)) * timelineStringHeaderBytes
					}
					memory.ReleaseQueryBytes(projectionBytes - retainedBytes)
					match := timelineRow{
						PageRow: PageRow{
							Row:      store.Row{TS: row.Row.TS, Line: line},
							Position: PagePosition(strings.Clone(string(row.Position))),
						},
						IDs: ids, Event: event, Previous: strings.Clone(previous), HasPrevious: hasPrevious,
						reservedBytes: retainedBytes + contextBytes,
					}
					if len(results) == timelineMatchLimit {
						omitted = true
						evictedBytes := results[first].reservedBytes
						results[first] = match
						first = (first + 1) % timelineMatchLimit
						memory.ReleaseQueryBytes(evictedBytes)
					} else {
						results = append(results, match)
					}
				} else {
					memory.ReleaseQueryBytes(projectionBytes)
				}
				if err := previousMemory.grow(lineBytes); err != nil {
					return err
				}
				previous = strings.Clone(row.Row.Line)
				previousMemory.keep(lineBytes)
				hasPrevious = true
			}
			more = page.More
			if more {
				last := page.Rows[len(page.Rows)-1].Position
				if err := anchorMemory.grow(uint64(len(last))); err != nil {
					return err
				}
				req.After = PagePosition(strings.Clone(string(last)))
				anchorMemory.keep(uint64(len(last)))
			}
			return nil
		})
		if err != nil {
			return nil, false, err
		}
		if !more {
			break
		}
	}
	if first != 0 {
		// Rotate the rolling window into ascending source order in-place.
		slices.Reverse(results[:first])
		slices.Reverse(results[first:])
		slices.Reverse(results)
	}
	return results, omitted, nil
}
