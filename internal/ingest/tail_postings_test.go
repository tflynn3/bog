package ingest

import (
	"testing"
	"time"
)

func TestTailPostingsCoverEverySupportedPredicate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event OCSFEvent
	}{
		{"authentication", OCSFEvent{Event: Event{ClassUID: Authentication, User: "ana", Status: Failure, SourceIP: "192.0.2.5"}}},
		{"http", OCSFEvent{Event: Event{ClassUID: HTTPActivity, Path: "/api/雪", Code: 200, SourceIP: "2001:db8::5"}}},
		{"process", OCSFEvent{Event: Event{ClassUID: ProcessActivity}, ActivityID: LaunchProcess, CommandLine: "/bin/true"}},
		{"account", OCSFEvent{Event: Event{ClassUID: AccountChange, SourceIP: "192.0.2.6"}, ActivityID: CreateAccount, UserUID: "42"}},
		{"class only", OCSFEvent{Event: Event{ClassUID: Authentication}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := tc.event
			ts := time.Unix(1234, 567)
			postings := e.AppendTailPostings(nil, ts, 7, 10, 20, 30)
			if n := len(e.AppendPostings(nil, ts, 7, 10, 20, 30)); len(postings) != n {
				t.Fatalf("got %d tail postings, want %d", len(postings), n)
			}
			byKey := make(map[uint64]Posting, len(postings))
			for _, p := range postings {
				if _, exists := byKey[p.Key]; exists {
					t.Fatalf("duplicate posting key %x", p.Key)
				}
				byKey[p.Key] = p
			}
			for _, filter := range []OCSFFilter{
				{EventFilter: EventFilter{ClassUID: e.ClassUID}},
				{EventFilter: EventFilter{ClassUID: e.ClassUID, User: e.User, Path: e.Path}},
				{EventFilter: EventFilter{ClassUID: e.ClassUID, Status: e.Status, Code: e.Code}},
				{EventFilter: EventFilter{ClassUID: e.ClassUID, User: e.User, Path: e.Path, Status: e.Status, Code: e.Code}},
				{EventFilter: EventFilter{ClassUID: e.ClassUID}, SourceIP: e.SourceIP},
				{EventFilter: EventFilter{ClassUID: e.ClassUID}, ActivityID: e.ActivityID, UserUID: e.UserUID, CommandLine: e.CommandLine},
			} {
				key := filter.TailIndexKey()
				p, ok := byKey[key]
				if !ok || p != (Posting{key, 7, 1234, 567, 10, 20, 30}) {
					t.Errorf("filter %+v got posting %+v, present=%v", filter, p, ok)
				}
			}
		})
	}
}
