package ingest

import (
	"net/url"
	"strings"
)

// TimelineIdentifiers returns exact identifiers recognized in a retained line.
func TimelineIdentifiers(line string) map[string][]string {
	ids := make(map[string][]string)
	if e, ok := mapSSHSignIn(line); ok {
		ids["user"] = append(ids["user"], e.User)
		ids["host"] = append(ids["host"], strings.Fields(line)[3])
	} else if _, ok := mapCommonLog(line); ok {
		m := commonLog.FindStringSubmatch(line)
		_, query, found := strings.Cut(m[4], "?")
		if found {
			if values, err := url.ParseQuery(query); err == nil {
				ids["request"] = append(ids["request"], values["request_id"]...)
			}
		}
	}
	for _, field := range strings.Fields(line) {
		key, value, ok := strings.Cut(field, "=")
		if !ok || value == "" {
			continue
		}
		if key == "request_id" {
			key = "request"
		}
		if key == "user" || key == "host" || key == "request" && strings.HasPrefix(field, "request_id=") {
			ids[key] = append(ids[key], value)
		}
	}
	return ids
}
