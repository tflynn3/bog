package ingest

import "testing"

func TestMapEvent(t *testing.T) {
	const (
		ssh    = "Jan  2 00:00:01 example sshd[42]: "
		clf    = ` - - [02/Jan/2026:00:00:04 +0000] "GET / HTTP/1.1" 200 1`
		web    = "192.0.2.20 - - [02/Jan/2026:00:00:04 +0000] "
		sha256 = "ED25519 SHA256:TF3K3SNLTS7k8BWvXckPPJ/LS8SzajXlzaxElnK2zZI"
	)
	for _, tt := range []struct {
		name, line string
		want       Event
	}{
		{"accepted", ssh + "Accepted password for Ana from 192.0.2.10 port 4242 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "Ana", Status: Success}},
		{"failed unknown user", ssh + "Failed password for invalid user bob from 192.0.2.10 port 1 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "bob", Status: Failure}},
		{"accepted public key without fingerprint", ssh + "Accepted publickey for ana from 192.0.2.10 port 4242 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "ana", Status: Success}},
		{"accepted public key with fingerprint", ssh + "Accepted publickey for Ana from 2001:0DB8:0:0:0:0:0:8 port 65535 ssh2: " + sha256, Event{ClassUID: Authentication, SourceIP: "2001:db8::8", User: "Ana", Status: Success}},
		{"failed public key with fingerprint", ssh + "Failed publickey for ana from fd00:0::8 port 4242 ssh2: RSA MD5:15:ab:dc:ae:22:ed:a2:78:c4:20:fa:24:56:90:ac:3f", Event{ClassUID: Authentication, SourceIP: "fd00::8", User: "ana", Status: Failure}},
		{"failed public key for invalid user", ssh + "Failed publickey for invalid user bob from ::1 port 22 ssh2", Event{ClassUID: Authentication, SourceIP: "::1", User: "bob", Status: Failure}},
		{"failed public key for invalid user with fingerprint", ssh + "Failed publickey for invalid user bob from ::FFFF:192.0.2.10 port 22 ssh2: " + sha256, Event{ClassUID: Authentication, SourceIP: "::ffff:192.0.2.10", User: "bob", Status: Failure}},
		{"IPv6 SSH password", ssh + "Accepted password for ana from 2001:db8::1 port 4242 ssh2", Event{ClassUID: Authentication, SourceIP: "2001:db8::1", User: "ana", Status: Success}},
		{"host ending in delimiter", "Jan  2 00:00:01 edge]: sshd[42]: Accepted password for Ana from 192.0.2.10 port 22 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "Ana", Status: Success}},
		{"ASCII vertical tab in host", "Jan  2 00:00:01 edge\vnode sshd[42]: Accepted password for Ana from 192.0.2.10 port 22 ssh2", Event{ClassUID: Authentication, SourceIP: "192.0.2.10", User: "Ana", Status: Success}},
		{"non-ASCII username", ssh + "Accepted password for Åna from ::1 port 22 ssh2", Event{ClassUID: Authentication, SourceIP: "::1", User: "Åna", Status: Success}},
		{"ASCII vertical tab in username", ssh + "Accepted password for A\vna from ::1 port 22 ssh2", Event{}},
		{"bad SSH separator", ssh + "Accepted password for Ana  from ::1 port 22 ssh2", Event{}},
		{"signed SSH port", ssh + "Accepted password for Ana from ::1 port +22 ssh2", Event{}},
		{"bad SSH port", ssh + "Failed publickey for ana from 192.0.2.10 port 65536 ssh2", Event{}},
		{"zero SSH port", ssh + "Failed publickey for ana from 192.0.2.10 port 0 ssh2", Event{}},
		{"bad SSH time", "Jan  2 24:00:01 example sshd[42]: Accepted publickey for ana from ::1 port 22 ssh2", Event{}},
		{"inconsistent SSH password outcome", ssh + "Accepted password for invalid user ana from 192.0.2.10 port 4242 ssh2", Event{}},
		{"inconsistent SSH public key outcome", ssh + "Accepted publickey for invalid user ana from ::1 port 4242 ssh2", Event{}},
		{"unsupported SSH method", ssh + "Accepted keyboard-interactive for ana from ::1 port 22 ssh2", Event{}},
		{"password with fingerprint", ssh + "Accepted password for ana from ::1 port 22 ssh2: " + sha256, Event{}},
		{"incomplete key fingerprint", ssh + "Failed publickey for ana from ::1 port 22 ssh2: ED25519 SHA256:", Event{}},
		{"unexpected SSH suffix", ssh + "Accepted publickey for ana from ::1 port 22 ssh2 session=42", Event{}},
		{"trailing SSH data", ssh + "Accepted publickey for ana from ::1 port 22 ssh2: " + sha256 + " extra", Event{}},
		{"malformed SSH IPv6", ssh + "Failed publickey for ana from 2001:db8:::8 port 22 ssh2", Event{}},
		{"zone in SSH IPv6", ssh + "Failed publickey for ana from fe80::1%eth0 port 22 ssh2", Event{}},
		{"query string and escaped path", web + `"PATCH /a%2Fb?x=2 HTTP/1.1" 404 -`, Event{ClassUID: HTTPActivity, SourceIP: "192.0.2.20", Method: "PATCH", Path: "/a%2Fb", Code: 404}},
		{"numeric IPv6 HTTP", "2001:0DB8:0:0::1" + clf, Event{ClassUID: HTTPActivity, SourceIP: "2001:db8::1", Method: "GET", Path: "/", Code: 200}},
		{"lowercase hex IPv6 HTTP", "fd00:0::1" + clf, Event{ClassUID: HTTPActivity, SourceIP: "fd00::1", Method: "GET", Path: "/", Code: 200}},
		{"uppercase hex IPv6 HTTP with SSH marker", `FD00:0::1 sshd[ - [02/Jan/2026:00:00:04 +0000] "GET / HTTP/1.1" 200 1`, Event{ClassUID: HTTPActivity, SourceIP: "fd00::1", Method: "GET", Path: "/", Code: 200}},
		{"compressed IPv6 HTTP", "::1" + clf, Event{ClassUID: HTTPActivity, SourceIP: "::1", Method: "GET", Path: "/", Code: 200}},
		{"bad IPv4", "192.0.2.256" + clf, Event{}},
		{"malformed HTTP IPv6", "2001:db8:::8" + clf, Event{}},
		{"bracketed HTTP IPv6", "[2001:db8::8]" + clf, Event{}},
		{"HTTP IPv6 CIDR", "2001:db8::8/32" + clf, Event{}},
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
