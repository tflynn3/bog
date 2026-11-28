package ingest

import "testing"

func TestMapEvent(t *testing.T) {
	const (
		ssh = "Jan  2 00:00:01 example sshd[42]: "
		web = "192.0.2.20 - - [02/Jan/2026:00:00:04 +0000] "
	)
	for _, tt := range []struct {
		name, line string
		want       Event
	}{
		{"accepted", ssh + "Accepted password for Ana from 192.0.2.10 port 4242 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "Ana", Status: Success}},
		{"failed unknown user", ssh + "Failed password for invalid user bob from 192.0.2.10 port 1 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "bob", Status: Failure}},
		{"query string and escaped path", web + `"PATCH /a%2Fb?x=2 HTTP/1.1" 404 -`, Event{ClassUID: HTTPActivity, SourceIP: "192.0.2.20", Method: "PATCH", Path: "/a%2Fb", Code: 404}},
		{"public key", ssh + "Accepted publickey for ana from 192.0.2.10 port 4242 ssh2", Event{}},
		{"IPv6 SSH", ssh + "Accepted password for ana from 2001:db8::1 port 4242 ssh2", Event{}},
		{"bad SSH port", ssh + "Failed password for ana from 192.0.2.10 port 65536 ssh2", Event{}},
		{"inconsistent SSH outcome", ssh + "Accepted password for invalid user ana from 192.0.2.10 port 4242 ssh2", Event{}},
		{"bad IPv4", `192.0.2.256 - - [02/Jan/2026:00:00:04 +0000] "GET / HTTP/1.1" 200 1`, Event{}},
		{"IPv6 HTTP", `2001:db8::1 - - [02/Jan/2026:00:00:04 +0000] "GET / HTTP/1.1" 200 1`, Event{}},
		{"combined log", web + `"GET / HTTP/1.1" 200 1 "-" "agent"`, Event{}},
		{"invalid HTTP status", web + `"GET / HTTP/1.1" 099 1`, Event{}},
		{"invalid date", `192.0.2.20 - - [32/Jan/2026:00:00:04 +0000] "GET / HTTP/1.1" 200 1`, Event{}},
		{"embedded newline", web + "\"GET /x\ny HTTP/1.1\" 200 1", Event{}},
		{"raw", "app queue=jobs depth=7", Event{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := MapEvent(tt.line)
			if got != tt.want || ok != (tt.want.ClassUID != 0) {
				t.Fatalf("MapEvent = %+v, %t, want %+v", got, ok, tt.want)
			}
		})
	}
}
