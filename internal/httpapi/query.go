package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"runtime/trace"
	"strings"
	"time"

	"bog/internal/store"
)

func writeQueryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrQueryWorkExhausted):
		if observed, ok := w.(*searchResponseWriter); ok {
			observed.workBudgetExhausted = true
		}
		http.Error(w, "query work budget exhausted", http.StatusServiceUnavailable)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "request cancelled", http.StatusRequestTimeout)
	case errors.Is(err, ErrCaptureExpired):
		http.Error(w, "query capture expired", http.StatusGone)
	case errors.Is(err, ErrQueryResponseCapacityExhausted):
		http.Error(w, ErrQueryResponseCapacityExhausted.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, ErrQueryScanCapacityExhausted):
		http.Error(w, ErrQueryScanCapacityExhausted.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, ErrQueryCaptureCapacityExhausted):
		http.Error(w, ErrQueryCaptureCapacityExhausted.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, ErrQueryCapacityExhausted):
		http.Error(w, "query capacity exhausted", http.StatusServiceUnavailable)
	case errors.Is(err, store.ErrInvalidQueryCursor):
		http.Error(w, "invalid cursor", http.StatusBadRequest)
	default:
		var oversized *oversizedQueryRecord
		if errors.As(err, &oversized) {
			http.Error(w, oversized.Error(), http.StatusUnprocessableEntity)
			return
		}
		http.Error(w, "query failed", http.StatusInternalServerError)
	}
}

// ServeQueryRetirement retires a capture using the cursor query parameter.
// The caller is responsible for routing and method validation.
func (a *API) ServeQueryRetirement(w http.ResponseWriter, r *http.Request) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	tokens := params["cursor"]
	if err != nil || len(tokens) != 1 || tokens[0] == "" {
		http.Error(w, "invalid cursor", http.StatusBadRequest)
		return
	}
	switch a.retireQueryCapture(tokens[0], projectCursorScopeFor(r.Context())) {
	case nil:
		w.WriteHeader(http.StatusNoContent)
	case store.ErrInvalidQueryCursor:
		http.Error(w, "invalid cursor", http.StatusBadRequest)
	default:
		http.Error(w, "query failed", http.StatusInternalServerError)
	}
}

func (a *API) query(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if trace.IsEnabled() {
		var task *trace.Task
		ctx, task = trace.NewTask(ctx, "query")
		defer task.End()
		trace.Log(ctx, "query.peer", r.RemoteAddr)
		r = r.WithContext(ctx)
	}
	work := store.NewQueryWork(ctx, a.queryWorkBudget)
	tokenSize := cursorTokenSize
	if a.legacy != nil {
		tokenSize = legacyCursorReservation
	}
	scope := projectCursorScopeFor(r.Context())
	parse := trace.StartRegion(ctx, "query.parse")
	params, err := parseQuery(r, tokenSize, scope.export)
	parse.End()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if a.captures.startQuery() {
		defer a.captures.finishQuery()
	} else if params.cursor == "" {
		writeQueryError(w, ErrQueryCapacityExhausted)
		return
	}
	// A resume after Close still authenticates its cursor. The registry
	// rejects its capture before it can reach the source.
	if params.cursor != "" {
		if a.legacy != nil {
			a.resumeLegacyQuery(w, params, work)
		} else {
			a.resumeQuery(w, r, params.filter, params.limit, params.cursor, work)
		}
		return
	}
	if params.page {
		a.openQuery(w, r, params, work)
		return
	}
	a.ordinaryQuery(w, ctx, params, work)
}

func (a *API) ordinaryQuery(w http.ResponseWriter, ctx context.Context, params queryParams, work *store.QueryWork) {
	if trace.IsEnabled() {
		trace.Logf(ctx, "query.window", "%s", params.filter.Start.Format(time.RFC3339Nano))
	}
	resources := a.initResources()
	reserve := trace.StartRegion(ctx, "query.capture-reserve")
	err := resources.reserveSharedCapture()
	reserve.End()
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer resources.releaseSharedCapture()
	req := PageRequest{Filter: params.filter, Limit: params.limit, LastPositionOnly: true,
		EncodedBytes: a.maxResponseBytes, AllowDirectRelease: true}
	var releaseTransient func() error
	defer func() {
		if req.Capture != "" {
			a.captures.releaseTransient(req.Capture)
		}
		if releaseTransient != nil {
			a.captures.recordTransientRelease(releaseTransient())
		}
	}()
	response := a.newQueryResponse()
	defer response.release()
	for {
		var more bool
		err := a.withPage(ctx, req, work, func(result PageResult) error {
			defer trace.StartRegion(ctx, "query.response-encode").End()
			// Take ownership before inspecting rows or charging encoding work.
			if req.Capture == "" {
				req.Capture = result.Capture
			}
			if result.ReleaseTransient != nil {
				releaseTransient = result.ReleaseTransient
				if !req.AllowDirectRelease || req.Capture != "" || result.More && len(result.Rows) < req.Limit {
					return errPageSourceContract
				}
			}
			if result.Encoded != nil {
				if response.size != 0 || len(result.Rows) != 0 || result.More ||
					result.EncodedCount < 1 || result.EncodedCount > req.Limit || len(result.Encoded) == 0 ||
					len(result.Encoded) > req.EncodedBytes {
					return errPageSourceContract
				}
				wire := result.Encoded
				if err := response.reserved.grow(uint64(cap(wire))); err != nil {
					// The aggregate budget may fit the canonical body
					// but have no room for the retained input slack.
					if err := response.reserved.grow(uint64(len(wire))); err != nil {
						return err
					}
					wire = append(make([]byte, 0, len(wire)), wire...)
				}
				response.rows = append(response.rows, wire)
				response.size = len(wire)
				return nil
			}
			if len(result.Rows) > req.Limit {
				return errPageSourceContract
			}
			n, err := response.appendRows(result.Rows, work)
			if err != nil {
				return err
			}
			more = result.More && req.Capture != "" && n == len(result.Rows) && n < req.Limit
			if more {
				if n == 0 || !validOpaque(string(result.Rows[n-1].Position)) || result.Rows[n-1].Position == req.After {
					return errPageSourceContract
				}
				req.After = PagePosition(strings.Clone(string(result.Rows[n-1].Position)))
				req.Limit -= n
				req.EncodedBytes = 0
				req.AllowDirectRelease = false
			}
			return nil
		})
		if err != nil {
			response.release()
			writeQueryError(w, err)
			return
		}
		if !more {
			break
		}
	}
	if err := response.reserveDelivery(work); err != nil {
		response.release()
		writeQueryError(w, err)
		return
	}
	defer trace.StartRegion(ctx, "query.response-write").End()
	if !response.write(w, "") {
		return
	}
	// net/http can buffer small bodies until the handler returns. Deliver
	// the complete body before releasing its capture and response charge.
	if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		trace.Log(ctx, "query.delivery-error", err.Error())
	}
}

func (a *API) openQuery(w http.ResponseWriter, r *http.Request, params queryParams, work *store.QueryWork) {
	capture, err := a.captures.reserve(a.initResources().captures)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	cursorMayHaveReached := false
	defer func() { a.captures.done(capture, !cursorMayHaveReached) }()

	response := a.newQueryResponse()
	defer response.release()
	var token string
	if a.legacy != nil {
		token, err = a.prepareLegacyOpening(capture, params, &response, work)
	} else {
		token, err = a.prepareRetainedOpening(r.Context(), capture, params, &response, work)
	}
	if err == nil && token != "" {
		// Register the plan before the client can see the token. The opening
		// request holds its reference through delivery and failure cleanup.
		err = a.captures.publish(capture)
	}
	if err == nil {
		err = work.Charge()
	}
	if err != nil {
		response.release()
		writeQueryError(w, err)
		return
	}
	if projectCursorScopeFor(r.Context()).export && !authorizeExportPublication(w, r) {
		return
	}
	if token == "" {
		response.write(w, "")
		return
	}
	response.writeOpening(w, token, &cursorMayHaveReached)
}
