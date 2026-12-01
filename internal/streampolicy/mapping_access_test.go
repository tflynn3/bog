package streampolicy_test

import (
	"sync"
	"testing"

	"bog/internal/streampolicy"
)

func TestMappingControlGrants(t *testing.T) {
	var engine streampolicy.Engine
	if err := engine.AuthorizeMappingControl("alice", scopeA); err != streampolicy.ErrDenied {
		t.Fatalf("unconfigured engine = %v, want denial", err)
	}
	revision := streampolicy.Revision{
		Number: 1,
		Streams: []streampolicy.StreamPolicy{
			{Scope: scopeA}, {Scope: scopeB}, {Scope: scopeC},
		},
		Grants: []streampolicy.Grant{
			{Principal: "alice", Scope: scopeA, Query: true, ManageMappings: true},
			{Principal: "alice", Scope: scopeB, Query: true},
			{Principal: "alice", Scope: scopeC, ManageMappings: true},
			{Principal: "bob", Scope: scopeA, Ingest: true, Export: true},
		},
	}
	activate(t, &engine, revision)
	for _, tc := range []struct {
		name, principal string
		scope           streampolicy.Scope
		want            error
	}{
		{"both grants", "alice", scopeA, nil},
		{"search only", "alice", scopeB, streampolicy.ErrDenied},
		{"manage only in another tenant", "alice", scopeC, streampolicy.ErrDenied},
		{"another principal", "bob", scopeA, streampolicy.ErrDenied},
		{"unknown principal", "nobody", scopeA, streampolicy.ErrDenied},
		{"unknown stream", "alice", streampolicy.Scope{TenantID: scopeA.TenantID, StreamID: "missing"}, streampolicy.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := engine.AuthorizeMappingControl(tc.principal, tc.scope); err != tc.want {
				t.Fatalf("authorization = %v, want %v", err, tc.want)
			}
		})
	}
	if _, err := engine.AdmitQuery("alice", scopeC); err != streampolicy.ErrDenied {
		t.Fatalf("mapping management granted search: %v", err)
	}
	if _, err := engine.AdmitExport("alice", scopeA); err != streampolicy.ErrDenied {
		t.Fatalf("mapping management granted export: %v", err)
	}
	revision.Number++
	revision.Grants[0].ManageMappings = false
	activate(t, &engine, revision)
	if err := engine.AuthorizeMappingControl("alice", scopeA); err != streampolicy.ErrDenied {
		t.Fatalf("revoked mapping control = %v, want denial", err)
	}
	if _, err := engine.AdmitQuery("alice", scopeA); err != nil {
		t.Fatalf("search grant after revocation: %v", err)
	}
}

func TestMappingControlConcurrentActivation(t *testing.T) {
	const revisions = 1000
	// Consecutive revisions trade the grants. Every complete revision denies.
	revision := func(number uint64) streampolicy.Revision {
		return streampolicy.Revision{
			Number:  number,
			Streams: []streampolicy.StreamPolicy{{Scope: scopeA}},
			Grants: []streampolicy.Grant{{
				Principal: "alice", Scope: scopeA, Query: number%2 == 0, ManageMappings: number%2 != 0,
			}},
		}
	}
	var engine streampolicy.Engine
	activate(t, &engine, revision(1))
	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() {
		<-start
		for number := uint64(2); number <= revisions; number++ {
			if err := engine.Activate(revision(number)); err != nil {
				t.Errorf("activate %d: %v", number, err)
				return
			}
		}
	})
	for range 4 {
		workers.Go(func() {
			<-start
			for range revisions {
				if err := engine.AuthorizeMappingControl("alice", scopeA); err != streampolicy.ErrDenied {
					t.Errorf("combined grants across revisions: %v", err)
					return
				}
			}
		})
	}
	close(start)
	workers.Wait()
}
