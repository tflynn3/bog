package httpapi

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

type timelineWatchMatch struct {
	timelineRow
	position, previous, next TimelineWatchPosition
}

// The source strings and projections in a window are immutable. A delta
// edits a separately admitted copy of the window, so refusal leaves the
// previous complete chunk available for retry.
type timelineWatchWindow struct {
	matches []timelineWatchMatch
	omitted bool
	memory  queryReservation
}

const timelineWatchWindowBytes = 64 << 10 // Match and renderer slice backing.

func (w *timelineWatchWindow) clone() (*timelineWatchWindow, error) {
	clone := &timelineWatchWindow{memory: queryReservation{budget: w.memory.budget}, omitted: w.omitted}
	if err := clone.memory.grow(w.memory.bytes); err != nil {
		return nil, err
	}
	if w.matches != nil {
		clone.matches = append(make([]timelineWatchMatch, 0, timelineMatchLimit), w.matches...)
	}
	return clone, nil
}

func (w *timelineWatchWindow) close() {
	w.matches = nil
	w.memory.release()
}

func (w *timelineWatchWindow) project(raw TimelineWatchRow, key, value string, work *store.QueryWork) (timelineWatchMatch, error) {
	if err := work.Charge(1, queryDeliveryWork(len(raw.Line))); err != nil {
		return timelineWatchMatch{}, err
	}
	bound := timelineProjectionBound(raw.Line)
	if err := w.memory.grow(bound); err != nil {
		return timelineWatchMatch{}, err
	}
	line := strings.Clone(raw.Line)
	ids, event := ingest.MatchTimeline(line, key, value)
	if ids == nil {
		w.memory.ReleaseQueryBytes(bound)
		return timelineWatchMatch{}, nil
	}
	pos := raw.Position
	id := pos.Time.Format(time.RFC3339Nano) + "/" + strconv.FormatUint(pos.Ordinal, 10)
	bytes := timelineRowOverhead + 2*uint64(len(line)) + uint64(len(id))
	for _, values := range ids {
		bytes += uint64(cap(values)) * timelineStringHeaderBytes
	}
	if err := w.memory.grow(uint64(len(id))); err != nil {
		return timelineWatchMatch{}, err
	}
	w.memory.ReleaseQueryBytes(bound + uint64(len(id)) - bytes)
	return timelineWatchMatch{
		position: pos,
		timelineRow: timelineRow{
			PageRow: PageRow{Row: store.Row{TS: pos.Time, Line: line}, Position: PagePosition(id)},
			IDs:     ids, Event: event, reservedBytes: bytes,
		},
	}, nil
}

func (w *timelineWatchWindow) setNeighbor(match *timelineWatchMatch, row TimelineWatchRow, previous bool) error {
	key, raw, has := &match.next, &match.Next, &match.HasNext
	if previous {
		key, raw, has = &match.previous, &match.Previous, &match.HasPrevious
	}
	n, old := uint64(len(row.Line)), uint64(len(*raw))
	if err := w.memory.grow(n); err != nil {
		return err
	}
	*key, *raw, *has = row.Position, strings.Clone(row.Line), true
	w.memory.ReleaseQueryBytes(old)
	match.reservedBytes = match.reservedBytes - old + n
	return nil
}

func (w *timelineWatchWindow) baseline(ctx context.Context, capture TimelineWatchCapture, filter PageFilter, v timelineView, work *store.QueryWork) error {
	var previous TimelineWatchRow
	hasPrevious := false
	scratch := queryReservation{budget: w.memory.budget}
	defer scratch.release()
	return capture.Baseline(ctx, filter, work, func(raw TimelineWatchRow) error {
		if n := len(w.matches); n != 0 && !w.matches[n-1].HasNext {
			if err := w.setNeighbor(&w.matches[n-1], raw, false); err != nil {
				return err
			}
		}
		match, err := w.project(raw, v.Key, v.Value, work)
		if err != nil {
			return err
		}
		if match.IDs != nil {
			if hasPrevious {
				if err := w.setNeighbor(&match, previous, true); err != nil {
					return err
				}
			}
			if err := w.insert(len(w.matches), match); err != nil {
				return err
			}
		}
		n := uint64(len(raw.Line))
		if err := scratch.grow(n); err != nil {
			return err
		}
		previous = TimelineWatchRow{Position: raw.Position, Line: strings.Clone(raw.Line)}
		scratch.keep(n)
		hasPrevious = true
		return nil
	})
}

func (w *timelineWatchWindow) insert(i int, match timelineWatchMatch) error {
	if w.matches == nil {
		if err := w.memory.grow(timelineWatchWindowBytes); err != nil {
			return err
		}
		w.matches = make([]timelineWatchMatch, 0, timelineMatchLimit)
	}
	if len(w.matches) == timelineMatchLimit {
		w.omitted = true
		if i == 0 {
			w.memory.ReleaseQueryBytes(match.reservedBytes)
			return nil
		}
		w.memory.ReleaseQueryBytes(w.matches[0].reservedBytes)
		copy(w.matches[:i-1], w.matches[1:i])
		w.matches[i-1] = match
		return nil
	}
	w.matches = append(w.matches, timelineWatchMatch{})
	copy(w.matches[i+1:], w.matches[i:])
	w.matches[i] = match
	return nil
}

func (w *timelineWatchWindow) addDelta(raw TimelineWatchRow, baseline uint64, v timelineView, work *store.QueryWork) (bool, error) {
	if err := work.Charge(8); err != nil { // Binary search of the visible window.
		return false, err
	}
	i := sort.Search(len(w.matches), func(i int) bool {
		return w.matches[i].position.Compare(raw.Position) >= 0
	})
	if i < len(w.matches) && w.matches[i].position.Compare(raw.Position) == 0 {
		return false, nil // Stable timestamp/ordinal ID already present.
	}
	changed := false
	if i > 0 {
		left := &w.matches[i-1]
		if left.position.Ordinal < baseline && (!left.HasNext || raw.Position.Compare(left.next) < 0) {
			if err := w.setNeighbor(left, raw, false); err != nil {
				return false, err
			}
			changed = true
		}
	}
	if i < len(w.matches) {
		right := &w.matches[i]
		if right.position.Ordinal < baseline && (!right.HasPrevious || raw.Position.Compare(right.previous) > 0) {
			if err := w.setNeighbor(right, raw, true); err != nil {
				return false, err
			}
			changed = true
		}
	}
	if i == 0 && w.omitted {
		return changed, nil // This row cannot enter the newest-100 window.
	}
	match, err := w.project(raw, v.Key, v.Value, work)
	if err != nil || match.IDs == nil {
		return changed, err
	}
	return true, w.insert(i, match)
}

func (w *timelineWatchWindow) setContext(i int, neighbors TimelineWatchNeighbors) error {
	match := &w.matches[i]
	// Admit both copies before updating a pending result.
	n := uint64(len(neighbors.Previous.Line) + len(neighbors.Next.Line))
	if err := w.memory.grow(n); err != nil {
		return err
	}
	match.previous, match.next = neighbors.Previous.Position, neighbors.Next.Position
	match.Previous, match.Next = strings.Clone(neighbors.Previous.Line), strings.Clone(neighbors.Next.Line)
	match.HasPrevious, match.HasNext = neighbors.HasPrevious, neighbors.HasNext
	match.reservedBytes += n
	return nil
}

func (w *timelineWatchWindow) view(v timelineView) timelineView {
	v.Omitted = w.omitted
	v.Rows = make([]timelineRow, len(w.matches))
	for i, match := range w.matches {
		v.Rows[i] = match.timelineRow
	}
	return v
}
