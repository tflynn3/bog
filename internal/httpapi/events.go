package httpapi

import (
	"errors"
	"fmt"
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
	fields := []string{"start", "end", "limit", "class_uid", "src_endpoint.ip"}
	f := &req.Filter
	switch q.Get("class_uid") {
	case "1007":
		f.ClassUID = ingest.ProcessActivity
		fields = append(fields, "activity_id", "actor.user.uid", "process.cmd_line", "status_id")
	case "3001":
		f.ClassUID = ingest.AccountChange
		fields = append(fields, "activity_id", "actor.user.uid", "user.uid", "user.name", "status_id")
	case "3002":
		f.ClassUID = ingest.Authentication
		fields = append(fields, "user.name", "status_id")
	case "4002":
		f.ClassUID = ingest.HTTPActivity
		fields = append(fields, "http_request.url.path", "http_response.code")
	default:
		return req, errors.New("invalid class_uid: expected 1007, 3001, 3002 or 4002")
	}
	if err := checkQueryFields(q, fields...); err != nil {
		return req, err
	}
	req.Start, req.End, req.Limit, err = parseQueryBounds(q)
	if err != nil {
		return req, err
	}
	for _, field := range []struct {
		name string
		dst  *string
	}{
		{"user.name", &f.User},
		{"actor.user.uid", &f.ActorUID},
		{"user.uid", &f.UserUID},
		{"process.cmd_line", &f.CommandLine},
		{"http_request.url.path", &f.Path},
	} {
		if q.Has(field.name) {
			*field.dst = q.Get(field.name)
			if *field.dst == "" || !utf8.ValidString(*field.dst) {
				return req, fmt.Errorf("invalid %s", field.name)
			}
		}
	}
	if q.Has("src_endpoint.ip") {
		f.SourceIP = ingest.NormalizeIP(q.Get("src_endpoint.ip"))
		if f.SourceIP == "" {
			return req, errors.New("invalid src_endpoint.ip: expected an IPv4 or IPv6 address")
		}
	}
	if q.Has("status_id") {
		switch q.Get("status_id") {
		case "1":
			f.Status = ingest.Success
		case "2":
			f.Status = ingest.Failure
		default:
			return req, errors.New("invalid status_id: expected 1 or 2")
		}
	}
	if q.Has("activity_id") {
		switch q.Get("activity_id") {
		case "1":
			f.ActivityID = 1
		case "6":
			if f.ClassUID != ingest.AccountChange {
				return req, errors.New("invalid activity_id: expected 1 for Process Activity")
			}
			f.ActivityID = ingest.DeleteAccount
		default:
			return req, errors.New("invalid activity_id")
		}
	}
	if q.Has("http_response.code") {
		code := q.Get("http_response.code")
		f.Code, err = strconv.Atoi(code)
		if len(code) != 3 || !decimal.MatchString(code) || err != nil || f.Code < 100 || f.Code > 599 {
			return req, errors.New("invalid http_response.code: expected a status from 100 to 599")
		}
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
