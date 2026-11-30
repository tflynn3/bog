package httpapi

import (
	"context"
	"errors"
	"net/http"

	"bog/internal/store"
)

func (a *API) refreshTimelineWatch(w http.ResponseWriter, r *http.Request, source TimelineWatchSource, view timelineView, filter PageFilter, session *timelineWatchSession, work *store.QueryWork) error {
	pending := session.pending
	if pending != nil && pending.from == pending.through && (pending.window == nil || pending.repair == len(pending.window.matches)) {
		if err := work.Charge(); err != nil {
			return err
		}
		if pending.window == nil {
			session.next, session.pending = pending.through, nil
			setWatchHeaders(w, session.id, session.revision)
			w.WriteHeader(http.StatusNoContent)
			return nil
		}
		a.renderTimelineWatch(w, r, view, pending.window, work, func() error {
			old := session.window
			session.window, session.next, session.pending = pending.window, pending.through, nil
			session.revision++
			setWatchHeaders(w, session.id, session.revision)
			if old != nil {
				old.close()
			}
			return nil
		})
		return nil
	}
	return a.withTimelineWatchCapture(r.Context(), source, work, func(capture TimelineWatchCapture) error {
		head := capture.NextOrdinal()
		if head < session.next || pending != nil && head < pending.through {
			return errPageSourceContract
		}
		if pending == nil && head == session.next {
			if err := work.Charge(); err != nil {
				return err
			}
			setWatchHeaders(w, session.id, session.revision)
			w.WriteHeader(http.StatusNoContent)
			return nil
		}
		scan := queryReservation{budget: &a.initResources().scan}
		if err := scan.grow(capture.ScanBytes(false)); err != nil {
			return err
		}
		defer scan.release()
		if pending == nil {
			pending = &timelineWatchPending{from: session.next, through: head, limit: timelineWatchChunk}
			session.pending = pending
		}
		if pending.from < pending.through {
			if err := session.scanDelta(r.Context(), capture, view, filter, work); err != nil {
				return err
			}
		} else if err := session.repairNeighbors(r.Context(), capture, filter, work); err != nil {
			return err
		}
		if err := work.Charge(); err != nil {
			return err
		}
		setWatchHeaders(w, session.id, session.revision)
		w.WriteHeader(http.StatusAccepted)
		return nil
	})
}

func (s *timelineWatchSession) scanDelta(ctx context.Context, capture TimelineWatchCapture, view timelineView, filter PageFilter, work *store.QueryWork) error {
	pending := s.pending
	base := pending.window
	if base == nil {
		base = s.window
	}
	var revised *timelineWatchWindow
	defer func() {
		if revised != nil {
			revised.close()
		}
	}()
	changed := false
	end := pending.from + min(pending.through-pending.from, pending.limit)
	next, err := capture.Delta(ctx, filter, pending.from, pending.through, pending.limit, work, func(row TimelineWatchRow) error {
		if row.Position.Ordinal < pending.from || row.Position.Ordinal >= end {
			return errPageSourceContract
		}
		if revised == nil {
			var err error
			revised, err = base.clone()
			if err != nil {
				return err
			}
		}
		updated, err := revised.addDelta(row, s.next, view, work)
		changed = changed || updated
		return err
	})
	if errors.Is(err, store.ErrQueryWorkExhausted) && pending.limit > 1 {
		// Start with the failing interval, so a small final chunk also
		// shrinks on the very next attempt.
		pending.limit = max(1, (end-pending.from)/2)
		return nil
	}
	if err != nil {
		return err
	}
	if next != end {
		return errPageSourceContract
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if changed {
		if pending.window != nil {
			pending.window.close()
		}
		pending.window, revised = revised, nil
	}
	pending.from = next
	return nil
}

func (s *timelineWatchSession) repairNeighbors(ctx context.Context, capture TimelineWatchCapture, filter PageFilter, work *store.QueryWork) error {
	p := s.pending
	start := p.repair
	for n := 0; p.repair < len(p.window.matches) && n < timelineWatchRepairs; p.repair++ {
		match := p.window.matches[p.repair]
		if match.position.Ordinal < s.next {
			continue // New rows already updated this match's recorded neighbors.
		}
		neighbors, err := capture.Neighbors(ctx, filter, p.through, match.position, work)
		if errors.Is(err, store.ErrQueryWorkExhausted) && p.repair > start {
			return nil // Resume at the first unrepaired result.
		}
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.window.setContext(p.repair, neighbors); err != nil {
			return err
		}
		n++
	}
	return nil
}
