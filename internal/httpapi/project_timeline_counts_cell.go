package httpapi

import (
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

const projectTimelineCountLinesPath = projectTimelineCountsPath + "/lines"

// A cell carries a separate series selector even when the group is also an
// exact predicate. Its bounds describe one bucket, independent of the step.
type timelineCountCell struct {
	bucket timelineCountBucket
	class  int
	group  string
	series timelineCountValue
}

func (c timelineCountCell) link(filters url.Values) string {
	q := url.Values{
		"start":     {c.bucket.Start.UTC().Format(time.RFC3339Nano)},
		"end":       {c.bucket.End.UTC().Format(time.RFC3339Nano)},
		"class_uid": {strconv.Itoa(c.class)},
		"group":     {c.group},
		"series":    {c.series.String()},
	}
	for _, field := range eventPredicateFields(c.class) {
		if values, ok := filters[field]; ok {
			q[field] = values
		}
	}
	return projectTimelineCountLinesPath + "?" + q.Encode()
}

func parseTimelineCountCell(q url.Values) (timelineCountCell, EventRequest, error) {
	var cell timelineCountCell
	var req EventRequest
	class, err := parseEventClass(q)
	if err != nil {
		return cell, req, err
	}
	if err := checkEventQueryFields(q, class, "start", "end", "class_uid", "group", "series"); err != nil {
		return cell, req, err
	}
	req.Start, req.End, _, err = parseQueryBounds(q)
	if err != nil {
		return cell, req, err
	}
	if !req.Start.Before(req.End) {
		return cell, req, errors.New("invalid range: end must follow start")
	}
	group := q.Get("group")
	if !validTimelineCountGroup(class, group) {
		return cell, req, errors.New("invalid group for event class")
	}
	series, err := parseTimelineCountSeries(class, group, q.Get("series"))
	if err != nil {
		return cell, req, err
	}
	req.Filter, err = parseEventFilter(q, class)
	if err != nil {
		return cell, req, err
	}
	return timelineCountCell{timelineCountBucket{req.Start, req.End}, class, group, series}, req, nil
}

var (
	timelineCountProjectID = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,63}$")
	// HTTP methods use the same HTTP token grammar as the event projector.
	timelineCountMethodToken = regexp.MustCompile("^[!#$%&'*+.^_\x60|~0-9A-Za-z-]+$")
)

func parseTimelineCountSeries(class int, group, value string) (timelineCountValue, error) {
	switch group {
	case timelineCountProject:
		if !timelineCountProjectID.MatchString(value) {
			return timelineCountValue{}, errors.New("invalid project series")
		}
	case timelineCountHTTPMethod:
		if !timelineCountMethodToken.MatchString(value) {
			return timelineCountValue{}, errors.New("invalid HTTP method series")
		}
	default:
		// Predicate-backed groups share the class and type validation used
		// by event search. Parse this value independently of the filters.
		f, err := parseEventFilter(url.Values{group: {value}}, class)
		if err != nil {
			return timelineCountValue{}, err
		}
		switch group {
		case "activity_id":
			return timelineCountValue{Number: f.ActivityID}, nil
		case "status_id":
			return timelineCountValue{Number: f.Status}, nil
		case "http_response.code":
			return timelineCountValue{Number: f.Code}, nil
		case "src_endpoint.ip":
			value = f.SourceIP
		}
	}
	return timelineCountValue{Text: value}, nil
}
