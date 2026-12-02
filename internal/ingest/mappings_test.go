package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"bog/internal/store"
)

const mappingAuthRule = `{"class_uid":3002,"pattern":"^login (?P<user>\\S+) (?P<status>\\S+) (?P<ip>\\S+)$","fields":{
	"user.name":"${user}","status_id":"${status}","src_endpoint.ip":"${ip}"}}`

const mappingFallbackRule = `{"class_uid":3002,"pattern":"^login \\S+ (?:x|[12]) \\S+$","fields":{
	"user.name":"fallback","status_id":2,"src_endpoint.ip":"2001:0Db8:0::02"}}`

func compileTestMappings(t *testing.T, rules ...string) *EventProjector {
	t.Helper()
	p, err := CompileEventMappings([]byte(`{"mappings":[` + strings.Join(rules, ",") + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLocalEventProjection(t *testing.T) {
	p := compileTestMappings(t, mappingAuthRule, mappingFallbackRule,
		`{"class_uid":4002,"pattern":"edge (?P<method>\\S+) (?P<path>\\S+) (?P<code>\\S+)",
			"fields":{"http_request.http_method":"${method}","http_request.url.path":"${path}","http_response.code":"${code}"}}`,
		`{"class_uid":1007,"pattern":"^run (?:(?P<actor>\\S+):)?(?P<cmd>.*)$","fields":{
			"activity_id":1,"actor.user.uid":"${actor}","process.cmd_line":"${cmd}","status_id":1}}`,
		`{"class_uid":1007,"pattern":"^run (?P<cmd>.+)$","fields":{"activity_id":1,"process.cmd_line":"${cmd}"}}`,
		`{"class_uid":3001,"pattern":"^acct (?<activity>[0-9]+) (?<target>\\S+)$",
			"fields":{"activity_id":"${activity}","user.uid":"${target}","user.name":"local","actor.user.uid":"0"}}`,
		`{"class_uid":3002,"pattern":"^Jan .*sshd","fields":{"user.name":"shadow","status_id":2}}`)
	for _, tc := range []struct {
		name string
		line string
		want OCSFEvent
	}{
		{"first valid", "login Ana 1 2001:0db8::1", OCSFEvent{Event: Event{ClassUID: Authentication, User: "Ana", Status: 1, SourceIP: "2001:db8::1"}}},
		{"bad number falls through", "login Ana x 2001:0db8::1", OCSFEvent{Event: Event{ClassUID: Authentication, User: "fallback", Status: 2, SourceIP: "2001:db8::2"}}},
		{"bad address falls through", "login Ana 1 2001:db8::1%eno1", OCSFEvent{Event: Event{ClassUID: Authentication, User: "fallback", Status: 2, SourceIP: "2001:db8::2"}}},
		{"decimal capture", "login Ana 0002 192.0.2.1", OCSFEvent{Event: Event{ClassUID: Authentication, User: "Ana", Status: 2, SourceIP: "192.0.2.1"}}},
		{"http", "prefix edge PATCH /caf%C3%A9/%2f 599", OCSFEvent{Event: Event{ClassUID: HTTPActivity, Method: "PATCH", Path: "/caf%C3%A9/%2f", Code: 599}}},
		{"code out of domain", "edge GET /x 700", OCSFEvent{}},
		{"code invalid", "edge GET /x +200", OCSFEvent{}},
		{"numeric overflow", "edge GET /x 123456789000000000000000000000", OCSFEvent{}},
		{"invalid method", "edge () /x 200", OCSFEvent{}},
		{"process", "run ana:sudo id", OCSFEvent{Event: Event{ClassUID: ProcessActivity, Status: 1}, ActivityID: 1, ActorUID: "ana", CommandLine: "sudo id"}},
		{"unmatched capture falls through", "run sudo id", OCSFEvent{Event: Event{ClassUID: ProcessActivity}, ActivityID: 1, CommandLine: "sudo id"}},
		{"empty required capture", "run ", OCSFEvent{}},
		{"account", "acct 6 00023", OCSFEvent{Event: Event{ClassUID: AccountChange, User: "local"}, ActivityID: 6, ActorUID: "0", UserUID: "00023"}},
		{"invalid account activity", "acct 3 00023", OCSFEvent{}},
		{"built-in wins", "Jan  2 01:02:03 host sshd[12]: Accepted password for bob from 192.0.2.12 port 111 ssh2", OCSFEvent{Event: Event{ClassUID: Authentication, User: "bob", Status: 1, SourceIP: "192.0.2.12"}}},
		{"unknown raw line", "app warmed cache", OCSFEvent{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := p.Project(tc.line)
			if got != tc.want || ok != (tc.want.ClassUID != 0) {
				t.Fatalf("Project(%q) = %+v, %t, want %+v", tc.line, got, ok, tc.want)
			}
		})
	}
}

func TestProjectionBatchReusesOnlyValidExactTimestamps(t *testing.T) {
	p := compileTestMappings(t, mappingAuthRule)
	var batch ProjectionBatch
	for _, tc := range []struct {
		line  string
		class int
	}{
		{"Jan 2 01:02:03 edge sshd[12]: Accepted password for ana from 192.0.2.12 port 111 ssh2", Authentication},
		{"Jan 2 01:02:03 edge sshd[12]: Failed password for lee from 192.0.2.13 port 111 ssh2", Authentication},
		{"Jan 2 01:02:61 edge sshd[12]: Accepted password for ana from 192.0.2.12 port 111 ssh2", 0},
		{`192.0.2.12 - - [02/Jan/2026:01:02:03 +0000] "GET /a HTTP/1.1" 200 1`, HTTPActivity},
		{`192.0.2.13 - - [02/Jan/2026:01:02:03 +0000] "GET /b HTTP/1.1" 401 1`, HTTPActivity},
		{`192.0.2.13 - - [32/Jan/2026:01:02:03 +0000] "GET /b HTTP/1.1" 401 1`, 0},
		{"login Ana 1 192.0.2.12", Authentication},
	} {
		want, valid := p.Project(tc.line)
		got, ok := batch.Project(p, tc.line)
		if got.ClassUID != tc.class || ok != valid || got != want {
			t.Errorf("Project(%q) = %+v, %t, want %+v, %t", tc.line, got, ok, want, valid)
		}
	}
}

func TestCompileEventMappingsValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		want  string
	}{
		{"empty", "", "JSON"},
		{"wrong root", `[]`, "JSON"},
		{"missing mappings", `{}`, "mappings array"},
		{"null mappings", `{"mappings":null}`, "mappings array"},
		{"wrong mappings type", `{"mappings":{}}`, "/mappings"},
		{"extra member", `{"mappings":[],"extra":2}`, "extra"},
		{"trailing input", `{"mappings":[]} []`, "JSON"},
		{"duplicate mappings", `{"mappings":[],"mappings":[]}`, "mappings"},
		{"null rule", `{"mappings":[null]}`, "rule 1"},
		{"duplicate key", `{"mappings":[{"class_uid":3002,"pattern":"x","fields":{"user.name":"a","user.name":"b","status_id":1}}]}`, "user.name"},
		{"lone surrogate", `{"mappings":[{"class_uid":3002,"pattern":"x","fields":{"user.name":"\ud800","status_id":1}}]}`, "JSON"},
		{"wrong class type", strings.Replace(mappingAuthRule, "3002", `"3002"`, 1), "class_uid"},
		{"unsupported class", strings.Replace(mappingAuthRule, "3002", "1001", 1), "class_uid"},
		{"invalid pattern", strings.Replace(mappingAuthRule, "^login", "[", 1), "pattern"},
		{"unknown capture", strings.Replace(mappingAuthRule, "${user}", "${missing}", 1), `field "user.name": unknown capture "missing"`},
		{"ambiguous capture", strings.Replace(mappingAuthRule, "?P<status>", "?P<user>", 1), `duplicate named capture "user"`},
		{"interpolated value", strings.Replace(mappingAuthRule, "${user}", "prefix${user}", 1), "single"},
		{"missing required", strings.Replace(mappingAuthRule, `"status_id":"${status}",`, "", 1), `missing field "status_id"`},
		{"cross-class field", strings.Replace(mappingAuthRule, "src_endpoint.ip", "process.cmd_line", 1), "process.cmd_line"},
		{"unknown field", strings.Replace(mappingAuthRule, "src_endpoint.ip", "source", 1), "source"},
		{"numeric string", strings.Replace(mappingAuthRule, "${status}", "2", 1), "integer literal"},
		{"null numeric", strings.Replace(mappingAuthRule, `"${status}"`, "null", 1), "integer literal"},
		{"decimal numeric", strings.Replace(mappingAuthRule, `"${status}"`, "1.0", 1), "integer literal"},
		{"invalid status", strings.Replace(mappingAuthRule, `"${status}"`, "3", 1), "supported domain"},
		{"invalid HTTP code", `{"class_uid":4002,"pattern":"x","fields":{"http_request.http_method":"GET","http_request.url.path":"/x","http_response.code":700}}`, "http_response.code"},
		{"invalid process activity", `{"class_uid":1007,"pattern":"x","fields":{"process.cmd_line":"id","activity_id":6}}`, "activity_id"},
		{"wrong IP literal", strings.Replace(mappingAuthRule, "${ip}", "192.0.2.1/24", 1), "src_endpoint.ip"},
		{"nontext user", strings.Replace(mappingAuthRule, `"${user}"`, "12", 1), "string literal"},
		{"empty user", strings.Replace(mappingAuthRule, "${user}", "", 1), "invalid string literal"},
		{"too many captures", fmt.Sprintf(`{"class_uid":3001,"pattern":%q,"fields":{"activity_id":1}}`, strings.Repeat("(x)", maxMappingCaptures+1)), "capture groups"},
		{"too many instructions", `{"class_uid":3001,"pattern":"(?:ab){1000}(?:cd){1000}","fields":{"activity_id":1}}`, "instruction limit"},
		{"file too large", strings.Repeat(" ", MaxMappingBytes+1), "exceeds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := tc.input
			if strings.HasPrefix(input, `{"class_uid"`) {
				input = `{"mappings":[` + input + `]}`
			}
			if p, err := CompileEventMappings([]byte(input)); p != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("CompileEventMappings returned %v, %v, want error containing %q", p != nil, err, tc.want)
			}
		})
	}
}

func TestMappingIdentityAndBudget(t *testing.T) {
	a := compileTestMappings(t, mappingAuthRule, mappingFallbackRule)
	b := compileTestMappings(t,
		`{"fields":{"src_endpoint.ip":"${ip}","status_id":"${status}","user.name":"\u0024{user}"},
		   "pattern":"^login (?P<user>\\S+) (?P<status>\\S+) (?P<ip>\\S+)$","class_uid":3002}`,
		mappingFallbackRule)
	reordered := compileTestMappings(t, mappingFallbackRule, mappingAuthRule)
	changed := compileTestMappings(t, mappingAuthRule, strings.Replace(mappingFallbackRule, "fallback", "different", 1))
	var builtIn *EventProjector
	if a.MappingIdentity() != b.MappingIdentity() || a.MappingIdentity() == reordered.MappingIdentity() ||
		a.MappingIdentity() == changed.MappingIdentity() || a.MappingIdentity() == builtIn.MappingIdentity() ||
		compileTestMappings(t).MappingIdentity() != builtIn.MappingIdentity() {
		t.Fatal("mapping identity does not distinguish effective document changes")
	}
	if a.ScanScratchBytes() == 0 || builtIn.ScanScratchBytes() != 0 {
		t.Fatal("expected scratch reservation only for local mappings")
	}
	line := "login ana x 192.0.2.2"
	first := uint64(len(line)) + a.rules[0].workPerByte*uint64(len(line)+1)
	second := a.rules[1].workPerByte * uint64(len(line)+1)
	for _, tc := range []struct {
		budget uint64
		err    error
	}{
		{first - 1, store.ErrQueryWorkExhausted},
		{first, store.ErrQueryWorkExhausted},
		{first + second, nil},
	} {
		e, ok, err := a.ProjectWithWork(line, store.NewQueryWork(t.Context(), tc.budget))
		if !errors.Is(err, tc.err) || ok != (tc.err == nil) || (ok && e.User != "fallback") {
			t.Fatalf("work %d: %+v, %t, %v, want %v", tc.budget, e, ok, err, tc.err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := a.ProjectWithWork(line, store.NewQueryWork(ctx, first+second)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled projection = %v", err)
	}
	line = "Jan  2 01:02:03 host sshd[12]: Accepted password for bob from 192.0.2.12 port 111 ssh2"
	if e, ok, err := a.ProjectWithWork(line, store.NewQueryWork(t.Context(), uint64(len(line)))); err != nil || !ok || e.User != "bob" {
		t.Fatalf("built-in projection with no local work budget = %+v, %t, %v", e, ok, err)
	}
}
