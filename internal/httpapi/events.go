package httpapi

import (
	"errors"
	"log"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"unicode/utf8"

	"bog/internal/ingest"
	"bog/internal/store"
)

func parseEvents(r *http.Request) (EventRequest, error) {
	var req EventRequest
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return req, errors.New("invalid query")
	}
	if err := checkQueryFields(q, "start", "end", "limit", "class_uid", "user.name", "status_id", "http_request.url.path", "http_response.code"); err != nil {
		return req, err
	}
	req.Start, req.End, req.Limit, err = parseQueryBounds(q)
	if err != nil {
		return req, err
	}
	switch q.Get("class_uid") {
	case "3002":
		req.Filter.ClassUID = ingest.Authentication
		if q.Has("http_request.url.path") || q.Has("http_response.code") {
			return req, errors.New("HTTP Activity filters require class_uid=4002")
		}
		if q.Has("user.name") {
			req.Filter.User = q.Get("user.name")
			if req.Filter.User == "" || !utf8.ValidString(req.Filter.User) {
				return req, errors.New("invalid user.name")
			}
		}
		if q.Has("status_id") {
			switch q.Get("status_id") {
			case "1":
				req.Filter.Status = ingest.Success
			case "2":
				req.Filter.Status = ingest.Failure
			default:
				return req, errors.New("invalid status_id: expected 1 or 2")
			}
		}
	case "4002":
		req.Filter.ClassUID = ingest.HTTPActivity
		if q.Has("user.name") || q.Has("status_id") {
			return req, errors.New("Authentication filters require class_uid=3002")
		}
		if q.Has("http_request.url.path") {
			req.Filter.Path = q.Get("http_request.url.path")
			if req.Filter.Path == "" || !utf8.ValidString(req.Filter.Path) {
				return req, errors.New("invalid http_request.url.path")
			}
		}
		if q.Has("http_response.code") {
			code := q.Get("http_response.code")
			req.Filter.Code, err = strconv.Atoi(code)
			if len(code) != 3 || !decimal.MatchString(code) || err != nil || req.Filter.Code < 100 || req.Filter.Code > 599 {
				return req, errors.New("invalid http_response.code: expected a status from 100 to 599")
			}
		}
	default:
		return req, errors.New("invalid class_uid: expected 3002 or 4002")
	}
	return req, nil
}

var errEventResponseFull = errors.New("event response full")

func writeEventSourceError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrEventIndexUnavailable) {
		http.Error(w, ErrEventIndexUnavailable.Error(), http.StatusServiceUnavailable)
		return
	}
	writeQueryError(w, err)
}

func (a *API) events(w http.ResponseWriter, r *http.Request, source EventSource) {
	req, err := parseEvents(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if availability, ok := source.(EventSourceAvailability); ok {
		if err := availability.EventAvailability(); err != nil {
			writeEventSourceError(w, err)
			return
		}
	}
	if !a.captures.startQuery() {
		writeQueryError(w, ErrQueryCapacityExhausted)
		return
	}
	defer a.captures.finishQuery()

	resources := a.initResources()
	bounded, ok := source.(EventSourceScanBound)
	if !ok {
		writeQueryError(w, ErrQueryScanCapacityExhausted)
		return
	}
	req.ScanBytes = bounded.EventScanBytes(req)
	if req.ScanBytes == math.MaxUint64 {
		writeQueryError(w, ErrQueryScanCapacityExhausted)
		return
	}
	scan := queryReservation{budget: &resources.scan}
	if err := scan.grow(req.ScanBytes); err != nil {
		writeQueryError(w, err)
		return
	}
	defer scan.release()
	slot, err := a.captures.reserve(resources.captures)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer a.captures.done(slot, true)

	ctx := r.Context()
	work := store.NewQueryWork(ctx, a.queryWorkBudget)
	capture, err := source.OpenEvents(ctx, req, work)
	if err != nil {
		writeEventSourceError(w, err)
		return
	}
	defer func() {
		if err := capture.Close(); err != nil {
			log.Printf("release event capture: %v", err)
			a.captures.mu.Lock()
			a.captures.err = errors.Join(a.captures.err, err)
			a.captures.mu.Unlock()
		}
	}()

	response := a.newQueryResponse()
	defer response.release()
	visited := 0
	err = capture.Scan(ctx, req, work, func(row EventRow) error {
		visited++
		if visited > req.Limit {
			return errPageSourceContract
		}
		return response.appendEvent(row, work)
	})
	scan.release()
	if err == nil || errors.Is(err, errEventResponseFull) {
		err = response.reserveDelivery(work)
	}
	if err != nil {
		writeQueryError(w, err)
		return
	}
	response.write(w, "")
}
