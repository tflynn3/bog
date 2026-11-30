package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"bog/internal/store"
)

type queryParams struct {
	filter PageFilter
	limit  int
	page   bool
	cursor string
}

var decimal = regexp.MustCompile(`^[0-9]+$`)

func parseQuery(r *http.Request, tokenSize int, export bool) (queryParams, error) {
	var params queryParams
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return params, errors.New("invalid query")
	}
	if err := checkQueryFields(q, "start", "end", "contains", "limit", "page", "cursor"); err != nil {
		return params, err
	}
	start, end, limit, err := parseQueryBounds(q)
	if err != nil {
		return params, err
	}
	page, continuation := q.Has("page"), q.Has("cursor")
	cursor := q.Get("cursor")
	if (page && (q.Get("page") != "1" || continuation)) || (continuation && cursor == "") {
		return params, errors.New("invalid pagination")
	}
	page = page || (export && !continuation)
	// Reserve room for the largest cursor and ordinary headers within the
	// server's 1 MiB header limit, using the original request target.
	if page && len(r.RequestURI)+tokenSize+4096 > 1<<20 {
		return params, errors.New("query too large for continuation")
	}
	return queryParams{PageFilter{start, end, q.Get("contains")}, limit, page, cursor}, nil
}

func checkQueryFields(q url.Values, fields ...string) error {
	known := 0
	for _, field := range fields {
		if values, present := q[field]; present {
			known++
			if len(values) != 1 {
				return fmt.Errorf("invalid %s: must appear only once", field)
			}
		}
	}
	if known != len(q) {
		return errors.New("invalid parameter")
	}
	return nil
}

func parseQueryBounds(q url.Values) (start, end time.Time, limit int, err error) {
	if !q.Has("start") {
		return start, end, 0, errors.New("missing start")
	}
	start, err = store.ParseTime(q.Get("start"))
	if err != nil {
		return start, end, 0, errors.New("invalid start: expected an RFC3339 timestamp")
	}
	if !q.Has("end") {
		return start, end, 0, errors.New("missing end")
	}
	end, err = store.ParseTime(q.Get("end"))
	if err != nil {
		return start, end, 0, errors.New("invalid end: expected an RFC3339 timestamp")
	}
	if end.Before(start) {
		return start, end, 0, errors.New("invalid range: end precedes start")
	}
	limit = 500
	if q.Has("limit") {
		value := q.Get("limit")
		if !decimal.MatchString(value) {
			return start, end, 0, errors.New("invalid limit: expected decimal digits")
		}
		limit, err = strconv.Atoi(value)
		if err != nil || limit < 1 || limit > maxQueryLimit {
			return start, end, 0, fmt.Errorf("invalid limit: must be between 1 and %d", maxQueryLimit)
		}
	}
	return start, end, limit, nil
}
