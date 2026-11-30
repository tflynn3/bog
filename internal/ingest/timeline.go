package ingest

import (
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"
)

// MatchTimeline returns a matched line's identifiers and shared projection.
// A nil identifier map means no exact match. A zero class UID means the raw
// line matched and has no OCSF projection. Fields may refer to line.
func MatchTimeline(line, key, value string) (map[string][]string, OCSFEvent) {
	fields, mapped := extractEvent(line)
	var ids map[string][]string
	switch fields.event.ClassUID {
	case Authentication:
		ids = map[string][]string{"user": {fields.event.User}, "host": {fields.sshHost}}
	case HTTPActivity:
		if key == "request" && fields.httpQuery != "" {
			values, err := url.ParseQuery(fields.httpQuery)
			if err == nil {
				requests := slices.DeleteFunc(values["request_id"], func(id string) bool {
					return id == "" || !utf8.ValidString(id)
				})
				ids = map[string][]string{"request": requests}
			}
		}
	default:
		ids = applicationIdentifiers(line)
	}
	if !slices.Contains(ids[key], value) {
		return nil, OCSFEvent{}
	}
	if mapped {
		return ids, OCSFEvent{Event: fields.event}
	}
	projected, _ := projectAudit(line)
	return ids, projected
}

func applicationIdentifiers(line string) map[string][]string {
	var ids map[string][]string
	for field := range strings.FieldsSeq(line) {
		key, value, ok := strings.Cut(field, "=")
		if !ok || value == "" {
			continue
		}
		switch key {
		case "request_id":
			key = "request"
		case "host", "user":
		default:
			continue
		}
		if ids == nil {
			ids = make(map[string][]string)
		}
		ids[key] = append(ids[key], value)
	}
	return ids
}
