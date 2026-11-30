package httpapi

import (
	"context"
	"encoding/hex"
	"errors"
	"log"
	"net/http"
	"strconv"

	"bog/internal/store"
)

const (
	timelineWatchPath     = "/timeline/watch"
	timelineWatchToken    = "Bog-Timeline-Watch"
	timelineWatchRevision = "Bog-Timeline-Revision"
	timelineWatchChunk    = 2048
	timelineWatchRepairs  = 8
)

var errTimelineWatchToken = store.ErrInvalidQueryCursor

func (a *API) timelineWithWatch(w http.ResponseWriter, r *http.Request, source TimelineWatchSource) {
	view, filter, err := parseTimelineQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !view.Searched {
		a.timeline(w, r)
		return
	}
	if !a.captures.startQuery() {
		writeQueryError(w, ErrQueryCapacityExhausted)
		return
	}
	defer a.captures.finishQuery()
	work := store.NewQueryWork(r.Context(), a.queryWorkBudget)
	a.openTimelineWatch(w, r, source, view, filter, work)
}

func (a *API) serveTimelineWatch(w http.ResponseWriter, r *http.Request, source TimelineWatchSource) {
	view, filter, err := parseTimelineQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !view.Searched {
		http.Error(w, "invalid filter", http.StatusBadRequest)
		return
	}
	id := r.Header.Get(timelineWatchToken)
	if id != "" {
		var raw [16]byte
		n, err := hex.Decode(raw[:], []byte(id[:min(len(id), 32)]))
		if err != nil || n != len(raw) || len(id) != 32 {
			writeQueryError(w, errTimelineWatchToken)
			return
		}
	}
	if !a.captures.startQuery() {
		writeQueryError(w, ErrQueryCapacityExhausted)
		return
	}
	defer a.captures.finishQuery()
	if r.Method == http.MethodDelete {
		if id == "" {
			writeQueryError(w, errTimelineWatchToken)
		} else if err := a.watch.retire(id, a.timelineWatchDigest(filter, view)); err != nil {
			writeQueryError(w, err)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		return
	}
	work := store.NewQueryWork(r.Context(), a.queryWorkBudget)
	if id == "" {
		if err := a.rebuildTimelineWatch(w, r, source, view, filter, work); err != nil {
			writeQueryError(w, err)
		}
		return
	}
	revision, err := strconv.ParseUint(r.Header.Get(timelineWatchRevision), 10, 64)
	if err != nil {
		writeQueryError(w, errTimelineWatchToken)
		return
	}
	session, err := a.watch.acquire(id, a.timelineWatchDigest(filter, view))
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer a.watch.done(session)

	switch {
	case revision > session.revision:
		writeQueryError(w, errTimelineWatchToken)
	case revision < session.revision:
		// The client might have stopped or lost delivery after a commit.
		a.renderTimelineWatch(w, r, view, session.window, work, func() error {
			setWatchHeaders(w, session)
			return nil
		})
	default:
		if err := a.refreshTimelineWatch(w, r, source, view, filter, session, work); err != nil {
			writeQueryError(w, err)
		}
	}
}

func (a *API) timelineWatchDigest(filter PageFilter, view timelineView) [32]byte {
	filter.Contains = view.Key + "\x00" + view.Value
	return a.filterDigest(filter)
}

func (a *API) openTimelineWatch(w http.ResponseWriter, r *http.Request, source TimelineWatchSource, view timelineView, filter PageFilter, work *store.QueryWork) {
	resources := a.initResources()
	window := &timelineWatchWindow{memory: queryReservation{budget: &resources.response}}
	session := &timelineWatchSession{
		filter: a.timelineWatchDigest(filter, view), window: window,
		memory: queryReservation{budget: &resources.response},
	}
	parked := false
	defer func() {
		if !parked {
			session.close()
		}
	}()
	err := a.withTimelineWatchBaseline(r.Context(), source, view, filter, window, work, func(next uint64) error {
		session.next = next
		a.renderTimelineWatch(w, r, view, window, work, func() error {
			if err := a.parkTimelineWatch(session); err != nil {
				// Static results can still be delivered if the Watch cache is
				// saturated. The browser can open a session on demand.
				return nil
			}
			parked = true
			setWatchHeaders(w, session)
			w.Header().Set("Server-Timing", `bog-timeline-watch;desc="`+session.id+`"`)
			return nil
		})
		return nil
	})
	if err != nil {
		writeQueryError(w, err)
	}
}

func (a *API) withTimelineWatchBaseline(ctx context.Context, source TimelineWatchSource, view timelineView, filter PageFilter, window *timelineWatchWindow, work *store.QueryWork, use func(uint64) error) error {
	return a.withTimelineWatchCapture(ctx, source, work, func(capture TimelineWatchCapture) error {
		scan := queryReservation{budget: &a.initResources().scan}
		if err := scan.grow(capture.ScanBytes(true)); err != nil {
			return err
		}
		err := window.baseline(ctx, capture, filter, view, work)
		scan.release()
		if err != nil {
			return err
		}
		return use(capture.NextOrdinal())
	})
}

// Rebuild a missing baseline using the same bounded ordinal scans as a live
// delta. Only a complete snapshot replaces the results already in the browser.
func (a *API) rebuildTimelineWatch(w http.ResponseWriter, r *http.Request, source TimelineWatchSource, view timelineView, filter PageFilter, work *store.QueryWork) error {
	var head uint64
	if err := a.withTimelineWatchCapture(r.Context(), source, work, func(capture TimelineWatchCapture) error {
		head = capture.NextOrdinal()
		return work.Charge()
	}); err != nil {
		return err
	}
	budget := &a.initResources().response
	session := &timelineWatchSession{
		filter: a.timelineWatchDigest(filter, view), claimed: true,
		memory: queryReservation{budget: budget},
		pending: &timelineWatchPending{
			through: head, limit: timelineWatchChunk,
			window: &timelineWatchWindow{memory: queryReservation{budget: budget}},
		},
	}
	if err := a.parkTimelineWatch(session); err != nil {
		session.close()
		return err
	}
	setWatchHeaders(w, session)
	w.WriteHeader(http.StatusAccepted)
	return nil
}

func (a *API) parkTimelineWatch(session *timelineWatchSession) error {
	if err := session.memory.grow(2048); err != nil { // Session, timer, and pending descriptor.
		return err
	}
	return a.watch.put(session)
}

func (a *API) withTimelineWatchCapture(ctx context.Context, source TimelineWatchSource, work *store.QueryWork, use func(TimelineWatchCapture) error) error {
	slot, err := a.captures.reserve(a.initResources().captures)
	if err != nil {
		return err
	}
	defer a.captures.done(slot, true)
	capture, err := source.OpenTimelineWatch(ctx, work)
	if err != nil {
		return err
	}
	defer func() {
		if err := capture.Close(); err != nil {
			log.Printf("release timeline Watch capture: %v", err)
			a.captures.mu.Lock()
			a.captures.err = errors.Join(a.captures.err, err)
			a.captures.mu.Unlock()
		}
	}()
	return use(capture)
}

func setWatchHeaders(w http.ResponseWriter, session *timelineWatchSession) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set(timelineWatchToken, session.id)
	w.Header().Set(timelineWatchRevision, strconv.FormatUint(session.revision, 10))
}

func (a *API) renderTimelineWatch(w http.ResponseWriter, r *http.Request, v timelineView, window *timelineWatchWindow, work *store.QueryWork, commit func() error) {
	memory := queryReservation{budget: &a.initResources().response}
	defer memory.release()
	body, err := a.prepareTimelineHTML(timelineTemplate, window.view(v), &memory, work)
	if err != nil {
		writeTimelineRenderError(w, err)
		return
	}
	if err := r.Context().Err(); err != nil {
		writeQueryError(w, err)
		return
	}
	if err := commit(); err != nil {
		writeQueryError(w, err)
		return
	}
	writeTimelineHTML(w, body)
}
