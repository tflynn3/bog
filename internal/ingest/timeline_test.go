package ingest

import "testing"

func TestTimelineIdentifiers(t *testing.T) {
	tests := []struct{ line, key, value string }{
		{"Jan  2 00:00:00 server sshd[12]: Accepted password for alice from 192.0.2.1 port 22 ssh2", "host", "server"},
		{"Jan  2 00:00:00 server sshd[12]: Accepted password for alice from 192.0.2.1 port 22 ssh2", "user", "alice"},
		{`192.0.2.1 - - [02/Jan/2026:00:00:00 +0000] "GET /?request_id=r%2B7 HTTP/1.1" 200 1`, "request", "r+7"},
		{"prefixuser=alice user=bob host=node request_id=r-7", "user", "bob"},
	}
	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			ids := TimelineIdentifiers(tt.line)
			found := false
			for _, v := range ids[tt.key] {
				if v == tt.value {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing %s=%q: %v", tt.key, tt.value, ids)
			}
		})
	}
	if len(TimelineIdentifiers("prefixuser=alice request_id_extra=x")["user"]) != 0 {
		t.Fatal("partial field matched")
	}
}
