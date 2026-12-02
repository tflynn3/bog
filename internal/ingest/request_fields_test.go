package ingest

import (
	"strings"
	"testing"
)

func TestRequestFields(t *testing.T) {
	access := func(query string) string {
		return `192.0.2.5 - - [02/Jan/2026:00:00:02 +0000] "GET /v1?` + query + ` HTTP/1.1" 200 17`
	}
	for _, tt := range []struct {
		name, line, service, id string
		match, fallback         bool
	}{
		{"whitespace", "start\tservice=api\u2003request_id=r-7\r\n café", "api", "r-7", true, false},
		{"duplicates", "service=wrong service=api request_id=r-7 request_id=no request_id=r-7", "api", "r-7", true, false},
		{"exact value", "service=api request_id=r-70", "api", "r-7", false, false},
		{"case", "service=Api request_id=r-7", "api", "r-7", false, false},
		{"complete fields", "backup_service=api request_id=r-7", "api", "r-7", false, false},
		{"nested fields", "msg=service=api msg=request_id=r-7", "api", "r-7", false, false},
		{"empty values", "service= request_id=r-7", "api", "r-7", false, false},
		{"application literal encoding", "service=api request_id=r%2D7", "api", "r%2D7", true, false},
		{"application no decoding", "service=api request_id=r%2D7", "api", "r-7", false, false},
		{"access encoding", access("service=api&request_id=r%2D7"), "api", "r-7", true, false},
		{"hostname access", strings.Replace(access("service=api&request_id=r%2D7"), "192.0.2.5", "edge-01.example.net", 1), "api", "r-7", true, false},
		{"hostname access encoded names", strings.Replace(access("%73ervice=api&request%5fid=r-7"), "192.0.2.5", "localhost", 1), "api", "r-7", true, false},
		{"hostname access no second decode", strings.Replace(access("service=api&request_id=%252F"), "192.0.2.5", "edge.example.net", 1), "api", "/", false, false},
		{"access encoded names", access("%73ervice=api&request%5fid=r-7"), "api", "r-7", true, false},
		{"access once", access("service=api&request_id=r%252D7"), "api", "r-7", false, false},
		{"access duplicates", access("service=api&service=aux&request_id=miss&request_id=a%2Bb"), "api", "a+b", true, false},
		{"access form space", access("service=api+edge&request_id=r%26%3D"), "api edge", "r&=", true, false},
		{"access malformed", access("service=api&request_id=r-7&other=%Q0"), "api", "r-7", false, false},
		{"access encoded byte", access("service=api&request_id=%FF"), "api", "\xff", true, false},
		{"access semicolon", access("service=api&request_id=r-7;ignored"), "api", "r-7;ignored", false, false},
		{"access credentials", strings.Replace(access("trace=x"), " - - ", " service=api request_id=r-7 ", 1), "api", "r-7", false, false},
		{"excess fields", "service=a service=b service=c service=d service=e service=f service=g service=h service=api request_id=r-7", "api", "r-7", true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := RequestFilter{tt.service, tt.id}
			if got := f.Matches(tt.line); got != tt.match {
				t.Fatalf("match = %v, want %v", got, tt.match)
			}
			found := false
			covered := RequestKeys(tt.line, func(key uint64) bool {
				found = found || key == f.Key()
				return true
			})
			if covered == tt.fallback || covered && found != tt.match {
				t.Fatalf("candidate coverage=%t found=%t", covered, found)
			}
			if tt.match && !MayHaveRequestFields([]byte(tt.line)) {
				t.Fatal("byte prefilter lost a match")
			}
		})
	}
}

func TestHostnameCommonLogDoesNotProjectOCSF(t *testing.T) {
	line := `edge.example.net - - [02/Jan/2026:00:00:02 +0000] "GET /v1?service=api&request_id=r-7 HTTP/1.1" 200 17`
	if _, ok := MapEvent(line); ok {
		t.Fatal("OCSF HTTP projection accepted a hostname in src_endpoint.ip")
	}
}
