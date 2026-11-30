package httpapi

import (
	"context"
	"errors"
	"strings"

	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	timelineRowOverhead       = 1024
	timelineStringHeaderBytes = 16 // Two words per string on 64-bit targets.
)

type timelineRow struct {
	PageRow
	IDs            map[string][]string
	Event          ingest.Event
	Mapped         bool
	Previous, Next string
	HasNext        bool
	reservedBytes  uint64
}

func timelineProjectionBound(line string) uint64 {
	// Cover the owned line, parser string allocations and fixed row and map
	// overhead. Each field can contribute to Fields scratch and growing ID slices.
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

func (a *API) readTimeline(ctx context.Context, filter PageFilter, key, value string, work *store.QueryWork, slot *queryCapture, memory *queryReservation) ([]timelineRow, bool, error) {
	req := PageRequest{Filter: filter, Limit: 128, Snapshot: true}
	var results []timelineRow
	var previous string
	scratch := queryReservation{budget: memory.budget}
	defer scratch.release()
	omitted := false
	for {
		more := false
		err := a.withPage(ctx, req, work, func(page PageResult) error {
			if req.Capture == "" {
				req.Capture = page.Capture
				slot.sourceID = page.Capture
			}
			if req.Capture == "" || len(page.Rows) > req.Limit || (page.More && len(page.Rows) == 0) {
				return errPageSourceContract
			}
			for _, row := range page.Rows {
				if err := work.Charge(uint64(len(row.Row.Line)/16 + 1)); err != nil {
					return err
				}
				if len(results) > 0 && !results[len(results)-1].HasNext {
					nextBytes := uint64(len(row.Row.Line))
					if err := memory.grow(nextBytes); err != nil {
						return err
					}
					last := &results[len(results)-1]
					last.Next = strings.Clone(row.Row.Line)
					last.HasNext = true
					last.reservedBytes += nextBytes
				}
				projectionBytes := timelineProjectionBound(row.Row.Line)
				if err := memory.grow(projectionBytes); err != nil {
					return err
				}
				// Fields in the retained projection may reference the input line.
				line := strings.Clone(row.Row.Line)
				ids := ingest.TimelineIdentifiers(line)
				match := false
				for _, v := range ids[key] {
					if v == value {
						match = true
						break
					}
				}
				if match {
					if len(results) == 100 {
						omitted = true
						evictedBytes := results[0].reservedBytes
						copy(results, results[1:])
						results[len(results)-1] = timelineRow{}
						results = results[:len(results)-1]
						memory.ReleaseQueryBytes(evictedBytes)
					}
					contextBytes := uint64(len(previous) + len(row.Position))
					if err := memory.grow(contextBytes); err != nil {
						return err
					}
					event, mapped := ingest.MapEvent(line)
					// Keep the line, the ID slices and at most one line's worth of decoded values.
					retainedBytes := timelineRowOverhead + 2*uint64(len(line))
					for _, values := range ids {
						retainedBytes += uint64(cap(values)) * timelineStringHeaderBytes
					}
					memory.ReleaseQueryBytes(projectionBytes - retainedBytes)
					results = append(results, timelineRow{
						PageRow: PageRow{
							Row:      store.Row{TS: row.Row.TS, Line: line},
							Position: PagePosition(strings.Clone(string(row.Position))),
						},
						IDs: ids, Event: event, Mapped: mapped, Previous: strings.Clone(previous),
						reservedBytes: retainedBytes + contextBytes,
					})
				} else {
					memory.ReleaseQueryBytes(projectionBytes)
				}
				scratch.release()
				if err := scratch.grow(uint64(len(row.Row.Line))); err != nil {
					return err
				}
				previous = strings.Clone(row.Row.Line)
			}
			more = page.More
			if more {
				last := page.Rows[len(page.Rows)-1].Position
				if !validOpaque(string(last)) || last == req.After {
					return errPageSourceContract
				}
				req.After = PagePosition(strings.Clone(string(last)))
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
	if req.Capture == "" {
		return nil, false, errors.New("missing capture")
	}
	return results, omitted, nil
}
