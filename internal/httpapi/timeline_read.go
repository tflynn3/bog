package httpapi

import (
	"bog/internal/ingest"
	"bog/internal/store"
	"context"
	"errors"
	"strings"
)

type timelineRow struct {
	PageRow
	IDs            map[string][]string
	Event          ingest.Event
	Mapped         bool
	Previous, Next string
	HasNext        bool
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
					if err := memory.grow(uint64(len(row.Row.Line))); err != nil {
						return err
					}
					results[len(results)-1].Next = strings.Clone(row.Row.Line)
					results[len(results)-1].HasNext = true
				}
				ids := ingest.TimelineIdentifiers(row.Row.Line)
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
						results = results[1:]
					}
					// Charge all retained projections, including data evicted from the rolling window.
					if err := memory.grow(uint64(len(row.Row.Line)*4 + len(previous) + len(row.Position) + 1024)); err != nil {
						return err
					}
					event, mapped := ingest.MapEvent(row.Row.Line)
					results = append(results, timelineRow{PageRow: PageRow{Row: store.Row{TS: row.Row.TS, Line: strings.Clone(row.Row.Line)}, Position: PagePosition(strings.Clone(string(row.Position)))}, IDs: ids, Event: event, Mapped: mapped, Previous: strings.Clone(previous)})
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
