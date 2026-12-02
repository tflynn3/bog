package ingest

import (
	"bytes"
	"hash/maphash"
	"math/bits"
	"net/url"
	"strings"
)

// RequestFilter selects a service and request ID on the same original row.
type RequestFilter struct {
	Service, RequestID string
}

var requestSeed = maphash.MakeSeed()

// Key identifies candidates within this process. Callers must verify the raw row.
func (f RequestFilter) Key() uint64 {
	return requestKey(maphash.String(requestSeed, f.Service), maphash.String(requestSeed, f.RequestID))
}

func requestKey(service, id uint64) uint64 { return service ^ bits.RotateLeft64(id, 32) }

func (f RequestFilter) Matches(line string) bool {
	var service, request bool
	valid := visitRequestFields(line, func(key, value string) {
		switch key {
		case "service":
			service = service || value == f.Service
		case "request_id":
			request = request || value == f.RequestID
		}
	})
	return valid && service && request
}

// RequestKeys visits candidate keys. Duplicate values on a row can match
// independently. False means the index must leave this row uncovered.
func RequestKeys(line string, visit func(uint64) bool) bool {
	var services, ids [8]uint64
	nService, nID := 0, 0
	complete := true
	if !visitRequestFields(line, func(key, value string) {
		switch key {
		case "service":
			complete = addRequestValue(services[:], &nService, value) && complete
		case "request_id":
			complete = addRequestValue(ids[:], &nID, value) && complete
		}
	}) || nService == 0 || nID == 0 {
		return true
	}
	if !complete {
		return false
	}
	for _, service := range services[:nService] {
		for _, id := range ids[:nID] {
			if !visit(requestKey(service, id)) {
				return false
			}
		}
	}
	return true
}

func addRequestValue(values []uint64, n *int, value string) bool {
	hash := maphash.String(requestSeed, value)
	for _, seen := range values[:*n] {
		if seen == hash {
			return true
		}
	}
	if *n == len(values) {
		return false
	}
	values[*n] = hash
	(*n)++
	return true
}

// MayHaveRequestFields avoids copying block decoder bytes for ordinary rows.
// An encoded parameter name still needs the Common Log Format parser.
func MayHaveRequestFields(line []byte) bool {
	return bytes.Contains(line, []byte("request_id=")) && bytes.Contains(line, []byte("service=")) ||
		bytes.IndexByte(line, '?') >= 0 && bytes.IndexByte(line, '%') >= 0
}

func visitRequestFields(line string, visit func(key, value string)) bool {
	plain := strings.Contains(line, "request_id=") && strings.Contains(line, "service=")
	if !plain && !(strings.Contains(line, "?") && strings.Contains(line, "%")) {
		return true
	}
	if strings.Contains(line, " HTTP/") {
		if fields, ok := mapCommonLog(line); ok {
			return visitRequestParameters(fields.httpQuery, visit)
		}
	}
	for field := range strings.FieldsSeq(line) {
		key, value, ok := strings.Cut(field, "=")
		if ok && value != "" && (key == "service" || key == "request_id") {
			visit(key, value)
		}
	}
	return true
}

// Decode URL query names and values once. A malformed query invalidates the
// entire set of fields, including any visited before the malformed parameter.
func visitRequestParameters(query string, visit func(key, value string)) bool {
	for parameter := range strings.SplitSeq(query, "&") {
		if strings.Contains(parameter, ";") {
			return false
		}
		key, value, _ := strings.Cut(parameter, "=")
		key, keyErr := url.QueryUnescape(key)
		value, valueErr := url.QueryUnescape(value)
		if keyErr != nil || valueErr != nil {
			return false
		}
		if value != "" && (key == "service" || key == "request_id") {
			visit(key, value)
		}
	}
	return true
}
