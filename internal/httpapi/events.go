package httpapi

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"runtime/trace"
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
	class, err := parseEventClass(q)
	if err != nil {
		return req, err
	}
	if err := checkEventQueryFields(q, class, "start", "end", "limit", "class_uid"); err != nil {
		return req, err
	}
	req.Start, req.End, req.Limit, err = parseQueryBounds(q)
	if err == nil {
		req.Filter, err = parseEventFilter(q, class)
	}
	return req, err
}

func parseEventClass(q url.Values) (int, error) {
	switch q.Get("class_uid") {
	case "1007":
		return ingest.ProcessActivity, nil
	case "3001":
		return ingest.AccountChange, nil
	case "3002":
		return ingest.Authentication, nil
	case "4002":
		return ingest.HTTPActivity, nil
	default:
		return 0, errors.New("invalid class_uid: expected 1007, 3001, 3002 or 4002")
	}
}

func eventPredicateFields(class int) []string {
	switch class {
	case ingest.ProcessActivity:
		return []string{"src_endpoint.ip", "activity_id", "actor.user.uid", "process.cmd_line", "status_id"}
	case ingest.AccountChange:
		return []string{"src_endpoint.ip", "activity_id", "actor.user.uid", "user.uid", "user.name", "status_id"}
	case ingest.Authentication:
		return []string{"src_endpoint.ip", "user.name", "status_id"}
	case ingest.HTTPActivity:
		return []string{"src_endpoint.ip", "http_request.url.path", "http_response.code"}
	default:
		return nil
	}
}

func checkEventQueryFields(q url.Values, class int, fields ...string) error {
	return checkQueryFields(q, append(fields, eventPredicateFields(class)...)...)
}

func parseEventFilter(q url.Values, class int) (ingest.OCSFFilter, error) {
	f := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: class}}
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
				return f, fmt.Errorf("invalid %s", field.name)
			}
		}
	}
	if q.Has("src_endpoint.ip") {
		f.SourceIP = ingest.NormalizeIP(q.Get("src_endpoint.ip"))
		if f.SourceIP == "" {
			return f, errors.New("invalid src_endpoint.ip: expected an IPv4 or IPv6 address")
		}
	}
	if q.Has("status_id") {
		switch q.Get("status_id") {
		case "1":
			f.Status = ingest.Success
		case "2":
			f.Status = ingest.Failure
		default:
			return f, errors.New("invalid status_id: expected 1 or 2")
		}
	}
	if q.Has("activity_id") {
		switch q.Get("activity_id") {
		case "1":
			f.ActivityID = 1
		case "6":
			if f.ClassUID != ingest.AccountChange {
				return f, errors.New("invalid activity_id: expected 1 for Process Activity")
			}
			f.ActivityID = ingest.DeleteAccount
		default:
			return f, errors.New("invalid activity_id")
		}
	}
	if q.Has("http_response.code") {
		value := q.Get("http_response.code")
		code, err := strconv.Atoi(value)
		if len(value) != 3 || !decimal.MatchString(value) || err != nil || code < 100 || code > 599 {
			return f, errors.New("invalid http_response.code: expected a status from 100 to 599")
		}
		f.Code = code
	}
	return f, nil
}

var errEventResponseFull = errors.New("event response full")

// ErrOCSFDisabled is returned by sources with an explicit raw-only policy.
var ErrOCSFDisabled = errors.New("OCSF disabled")

func writeEventSourceError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrOCSFDisabled) {
		http.Error(w, ErrOCSFDisabled.Error(), http.StatusForbidden)
		return
	}
	if errors.Is(err, ErrEventIndexUnavailable) {
		http.Error(w, ErrEventIndexUnavailable.Error(), http.StatusServiceUnavailable)
		return
	}
	writeQueryError(w, err)
}

func (a *API) events(w http.ResponseWriter, r *http.Request, source EventSource) {
	ctx := r.Context()
	defer trace.StartRegion(ctx, "events request").End()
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
	admission := eventAdmission{scan: queryReservation{budget: &resources.scan}}
	defer admission.release()
	work := store.NewQueryWork(ctx, a.queryWorkBudget)
	capture, err := admission.open(ctx, source, &req, work, func() (func(), error) {
		slot, err := a.captures.reserve(resources.captures)
		if err != nil {
			return nil, err
		}
		return func() { a.captures.done(slot, true) }, nil
	})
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
	if req.Limit >= 128 && response.maxBytes >= eventResponseChunkBytes {
		// Use the scan budget for temporary coalescing. A busy scan
		// budget can still use the ordinary per-record encoder.
		if err := admission.scan.grow(eventResponseChunkBytes); err == nil {
			response.eventChunk = make([]byte, 0, eventResponseChunkBytes)
		}
	}
	visited := 0
	err = capture.Scan(ctx, req, work, func(row EventRow) error {
		defer trace.StartRegion(ctx, "events response preparation").End()
		visited++
		if visited > req.Limit {
			return errPageSourceContract
		}
		return response.appendEvent(row, work)
	})
	if err == nil || errors.Is(err, errEventResponseFull) {
		err = response.reserveDelivery(work)
		if err == nil {
			response.flushEventChunk()
		}
	}
	response.eventChunk = nil
	admission.scan.release()
	if err != nil {
		writeQueryError(w, err)
		return
	}
	defer trace.StartRegion(ctx, "events response delivery").End()
	response.write(w, "")
}
