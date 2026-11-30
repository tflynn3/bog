package ingest

import (
	"testing"
	"time"
)

func TestProjectAudit(t *testing.T) {
	for _, tt := range []struct {
		name, line string
		want       OCSFEvent
	}{
		{"quoted command", "type=USER_CMD msg=audit(1767312000.001:42): pid=22 uid=0 auid=1001 ses=3 msg='cwd=\"/root\" cmd=\"echo it's addr=wrong\" terminal=pts/0 addr=192.0.2.10 res=success'",
			OCSFEvent{Event: Event{ClassUID: ProcessActivity, SourceIP: "192.0.2.10", Status: Success}, ActivityID: LaunchProcess, ActorUID: "1001", CommandLine: "echo it's addr=wrong"}},
		{"hex command", "node=host type=USER_CMD msg=audit(1767312000.001:42): auid=0 msg='cmd=7375646F20636166C3A9 addr=2001:0DB8:0:0::10 res=failed'",
			OCSFEvent{Event: Event{ClassUID: ProcessActivity, SourceIP: "2001:db8::10", Status: Failure}, ActivityID: LaunchProcess, ActorUID: "0", CommandLine: "sudo café"}},
		{"literal backslash", "type=USER_CMD cmd=\"echo C:\\tmp\\\"",
			OCSFEvent{Event: Event{ClassUID: ProcessActivity}, ActivityID: LaunchProcess, CommandLine: "echo C:\\tmp\\"}},
		{"create by ID", "type=ADD_USER msg=audit(1.2:3): uid=0 auid=1001 msg='op=add-user id=1002 exe=\"/usr/sbin/useradd\" hostname=? addr=? terminal=pts/0 res=success'",
			OCSFEvent{Event: Event{ClassUID: AccountChange, Status: Success}, ActivityID: CreateAccount, ActorUID: "1001", UserUID: "1002"}},
		{"delete by name", "type=DEL_USER msg=audit(1.2:4): uid=0 auid=1001 msg='op=delete-user acct=\"ana\" addr=192.0.2.9 res=failed'\x1dUID=\"root\" AUID=\"alice\"",
			OCSFEvent{Event: Event{ClassUID: AccountChange, SourceIP: "192.0.2.9", User: "ana", Status: Failure}, ActivityID: DeleteAccount, ActorUID: "1001"}},
		{"absent optional fields", "type=ADD_USER uid=42 auid=4294967295 acct=? id=-1 addr=? res=unknown",
			OCSFEvent{Event: Event{ClassUID: AccountChange}, ActivityID: CreateAccount}},
		{"address zone omitted", "type=USER_CMD cmd=\"x\" uid=42 auid=unset addr=fe80::1%eth0",
			OCSFEvent{Event: Event{ClassUID: ProcessActivity}, ActivityID: LaunchProcess, CommandLine: "x"}},
		{"unknown type", "type=EXECVE auid=42 cmd=\"echo nope\"", OCSFEvent{}},
		{"missing command", "type=USER_CMD auid=42 res=success", OCSFEvent{}},
		{"empty command", "type=USER_CMD cmd=\"\"", OCSFEvent{}},
		{"unknown command", "type=USER_CMD cmd=?", OCSFEvent{}},
		{"odd length hex", "type=USER_CMD cmd=123 res=success", OCSFEvent{}},
		{"bad hex", "type=USER_CMD cmd=not-hex", OCSFEvent{}},
		{"invalid UTF-8", "type=USER_CMD cmd=ffff", OCSFEvent{}},
		{"NUL command", "type=USER_CMD cmd=6c7300", OCSFEvent{}},
		{"unclosed command", "type=USER_CMD msg='cmd=\"ls res=success'", OCSFEvent{}},
		{"unclosed payload", "type=USER_CMD msg='cmd=\"ls\"", OCSFEvent{}},
		{"trailing text on quote", "type=USER_CMD cmd=\"ls\"extra", OCSFEvent{}},
		{"duplicate command", "type=USER_CMD cmd=\"ls\" msg='cmd=\"id\"'", OCSFEvent{}},
		{"command inside an unrelated field", "type=USER_CMD cwd=\"dir cmd=6c73\"", OCSFEvent{}},
		{"multiple records", "type=USER_CMD cmd=\"ls\"\ntype=DEL_USER id=123", OCSFEvent{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e, ok := ProjectEvent(tt.line)
			if e != tt.want || ok != (tt.want.ClassUID != 0) {
				t.Fatalf("ProjectEvent = %+v, %t, want %+v", e, ok, tt.want)
			}
		})
	}
}

func TestOCSFPostingKeysAndPredicates(t *testing.T) {
	for _, tt := range []struct {
		name, line string
		matching   OCSFFilter
		miss       OCSFFilter
		count      int
	}{
		{"account", "type=ADD_USER acct=ana id=123 auid=0 addr=2001:0db8::1 res=success",
			OCSFFilter{EventFilter: EventFilter{ClassUID: AccountChange, User: "ana", Status: Success}, ActivityID: CreateAccount, ActorUID: "0", UserUID: "123", SourceIP: "2001:db8::1"},
			OCSFFilter{EventFilter: EventFilter{ClassUID: AccountChange}, ActivityID: DeleteAccount}, 1},
		{"process", "type=USER_CMD cmd=\"ls -a\" auid=42 res=failed",
			OCSFFilter{EventFilter: EventFilter{ClassUID: ProcessActivity, Status: Failure}, CommandLine: "ls -a", ActorUID: "42"},
			OCSFFilter{EventFilter: EventFilter{ClassUID: ProcessActivity}, SourceIP: "192.0.2.10"}, 1},
		{"authentication", "Jan 2 00:00:01 host sshd[42]: Accepted password for ana from 192.0.2.10 port 4242 ssh2",
			OCSFFilter{EventFilter: EventFilter{ClassUID: Authentication, User: "ana", Status: Success}, SourceIP: "192.0.2.10"},
			OCSFFilter{EventFilter: EventFilter{ClassUID: Authentication, User: "ana", Status: Success}, SourceIP: "192.0.2.11"}, 4},
		{"HTTP", "192.0.2.20 - - [02/Jan/2026:00:00:04 +0000] \"GET /health?q=1 HTTP/1.1\" 200 1",
			OCSFFilter{EventFilter: EventFilter{ClassUID: HTTPActivity, Path: "/health", Code: 200}, SourceIP: "192.0.2.20"},
			OCSFFilter{EventFilter: EventFilter{ClassUID: HTTPActivity, Path: "/health", Code: 200}, SourceIP: "192.0.2.21"}, 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e, ok := ProjectEvent(tt.line)
			if !ok || !tt.matching.Matches(e) || tt.miss.Matches(e) {
				t.Fatalf("exact predicates failed for %+v", e)
			}
			ts := time.Unix(7, 45)
			postings := e.AppendPostings(nil, ts, 8, 9, 10, 11)
			if len(postings) != tt.count {
				t.Fatalf("got %d postings, want %d", len(postings), tt.count)
			}
			key := tt.matching.IndexKey()
			if tt.miss.IndexKey() != key {
				t.Fatal("post-filter changed the index key")
			}
			if tt.count == 4 && key != tt.matching.EventFilter.IndexKey() {
				t.Fatal("legacy index key changed")
			}
			for _, p := range postings {
				if p.Key == key && p.Time().Equal(ts) && p.Ordinal == 8 && p.Offset == 9 && p.Aux == 10 && p.Check == 11 {
					return
				}
			}
			t.Fatalf("no posting for filter %+v: %+v", tt.matching, postings)
		})
	}
}
