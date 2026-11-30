package ingest

import (
	"reflect"
	"testing"
)

func TestMatchTimeline(t *testing.T) {
	ssh := "Jan 2 00:00:01 edge-01 sshd[41]: Accepted password for ana from 192.0.2.7 port 4022 ssh2"
	publicKey := "Jan  2 00:00:00 edge-01 sshd[41]: Failed publickey for invalid user lee from 2001:0DB8::7 port 22 ssh2: RSA SHA256:key"
	clf := func(query string) string {
		return `192.0.2.4 - - [02/Jan/2026:00:00:04 +0000] "GET /v1/orders?` + query + ` HTTP/1.1" 503 532`
	}
	sshIDs := map[string][]string{"user": {"ana"}, "host": {"edge-01"}}
	app := "prefixuser=ana\tuser=bob\u2003host=edge-01 request_id=r%2B7 request_id=x=y request_id= request=ignored"
	audit := `type=USER_CMD msg=audit(1:4): auid=1000 user=ana msg='cmd="echo <worker>" addr=2001:db8::7 res=success'`
	tests := []struct {
		name, line, key, value string
		want                   map[string][]string
		class                  int
	}{
		{"ssh user", ssh, "user", "ana", sshIDs, Authentication},
		{"ssh host", ssh, "host", "edge-01", sshIDs, Authentication},
		{"ssh case", ssh, "user", "Ana", nil, 0},
		{"ssh host prefix", ssh, "host", "edge-0", nil, 0},
		{"ssh public key", publicKey, "user", "lee", map[string][]string{"user": {"lee"}, "host": {"edge-01"}}, Authentication},
		{"ssh invalid IP", "Jan 2 00:00:01 edge-01 sshd[41]: Accepted password for ana from 192.0.2.999 port 4022 ssh2", "user", "ana", nil, 0},
		{"ssh invalid port", "Jan 2 00:00:01 edge-01 sshd[41]: Accepted password for ana from 192.0.2.7 port 65536 ssh2", "host", "edge-01", nil, 0},
		{"ssh username containing equals", "Jan 2 00:00:01 edge-01 sshd[41]: Accepted password for host=other from 192.0.2.7 port 22 ssh2", "host", "other", nil, 0},
		{"clf decoded once", clf("request_id=r-%2537"), "request", "r-%37", map[string][]string{"request": {"r-%37"}}, HTTPActivity},
		{"clf double decoding excluded", clf("request_id=r-%2537"), "request", "r-7", nil, 0},
		{"clf repeat and encoded key", clf("unrelated=x&request%5Fid=r%2B7&request_id=&request_id=r+7"), "request", "r+7", map[string][]string{"request": {"r+7", "r 7"}}, HTTPActivity},
		{"clf partial identifier", clf("request_id_extra=r-7&request_id=r-70"), "request", "r-7", nil, 0},
		{"clf malformed query", clf("request_id=r-7&request_id=%zz"), "request", "r-7", nil, 0},
		{"clf malformed record", clf("request_id=r-7") + " trailing", "request", "r-7", nil, 0},
		{"application whitespace", app, "host", "edge-01", map[string][]string{"user": {"bob"}, "host": {"edge-01"}, "request": {"r%2B7", "x=y"}}, 0},
		{"application no decoding", app, "request", "r+7", nil, 0},
		{"application partial key", app, "user", "ana", nil, 0},
		{"application request name", app, "request", "ignored", nil, 0},
		{"application empty value", app, "request", "", nil, 0},
		{"audit mapped through a complete field", audit, "user", "ana", map[string][]string{"user": {"ana"}}, ProcessActivity},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ids, event := MatchTimeline(tt.line, tt.key, tt.value)
			if !reflect.DeepEqual(ids, tt.want) || event.ClassUID != tt.class {
				t.Fatalf("identifiers = %v, event = %+v, want %v and class %d", ids, event, tt.want, tt.class)
			}
			if tt.class != 0 {
				want, ok := ProjectEvent(tt.line)
				if !ok || event != want {
					t.Fatalf("timeline projection = %+v, shared projection = %+v, mapped = %t", event, want, ok)
				}
			}
		})
	}
}
