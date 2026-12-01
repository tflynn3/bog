package patterns

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestTypedPatternsKeepExactValues(t *testing.T) {
	lines := []string{
		"2026-01-01 01:00:00,024 INFO [worker-1] log.dispatch: dispatch job=Alpha attempt=-9223372036854775808 peer=/192.0.2.10:1000",
		"2026-01-01 01:00:01,540 INFO [worker-2] log.dispatch: dispatch job=beta attempt=+010 peer=/192.0.2.11:1000",
		"2026-01-01 01:00:02,123 INFO [worker-3] log.dispatch: dispatch job=gamma attempt=9223372036854775807 peer=/192.0.2.12:1000",
	}
	edit := newModel().edit(uint64(len(lines)))
	for _, line := range lines {
		edit.observe(line)
	}
	model := edit.model
	catalog := model.Catalog()
	if len(catalog) != 1 || len(catalog[0].Fields) != 3 {
		t.Fatalf("unexpected catalog: %+v", catalog)
	}
	gotPattern := catalog[0]
	job, attempt, peer := gotPattern.Fields[0], gotPattern.Fields[1], gotPattern.Fields[2]
	if job.Label != "job" || job.Type != String || attempt.Label != "attempt" || attempt.Type != Integer || peer.Type != IPv4 {
		t.Fatalf("unexpected field types: %+v", gotPattern.Fields)
	}
	id, fields, ok := model.Match(lines[0], Predicate{})
	if !ok || id != gotPattern.ID || !reflect.DeepEqual(fields, []Value{
		{job.ID, String, "Alpha", job.Label}, {attempt.ID, Integer, int64(math.MinInt64), attempt.Label}, {peer.ID, IPv4, "192.0.2.10", peer.Label},
	}) {
		t.Fatalf("first row gives %q, %+v, %v", id, fields, ok)
	}

	for _, tc := range []struct {
		name, id, op, value string
		indices             []int
		invalid             bool
	}{
		{name: "numeric equality", id: attempt.ID, op: "eq", value: "10", indices: []int{1}},
		{name: "inclusive lower bound", id: attempt.ID, op: "gte", value: "+010", indices: []int{1, 2}},
		{name: "max int64 exact", id: attempt.ID, op: "eq", value: "9223372036854775807", indices: []int{2}},
		{name: "IPv4", id: peer.ID, op: "eq", value: "192.0.2.11", indices: []int{1}},
		{name: "case sensitive", id: job.ID, op: "eq", value: "alpha"},
		{name: "string", id: job.ID, op: "eq", value: "Alpha", indices: []int{0}},
		{name: "overflow", id: attempt.ID, op: "eq", value: "9223372036854775808", invalid: true},
		{name: "non integer bound", id: job.ID, op: "gte", value: "1", invalid: true},
		{name: "bad address", id: peer.ID, op: "eq", value: "192.0.2.256", invalid: true},
		{name: "unknown slot", id: "f999", op: "eq", value: "0", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			predicate, err := model.Predicate(gotPattern.ID, tc.id, tc.op, tc.value)
			if tc.invalid {
				if err == nil {
					t.Fatal("accepted an invalid predicate")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var matched []int
			for i, line := range lines {
				if _, _, ok := model.Match(line, predicate); ok {
					matched = append(matched, i)
				}
			}
			if !reflect.DeepEqual(matched, tc.indices) {
				t.Fatalf("matched %v, want %v", matched, tc.indices)
			}
		})
	}

	reversed := newModel().edit(uint64(len(lines)))
	for i := len(lines) - 1; i >= 0; i-- {
		reversed.observe(lines[i])
	}
	if got := reversed.model.Catalog(); !reflect.DeepEqual(got, catalog) {
		t.Fatalf("different catalog after rebuilding in reverse: %+v", got)
	}
}

func TestModelWideningDoesNotModifyReaders(t *testing.T) {
	initial := newModel().edit(2)
	initial.observe("task completed value=1.2 attempt=1")
	initial.observe("task completed value=2.3 attempt=2")
	old := initial.model.Catalog()[0]
	newer := initial.model.edit(3)
	newer.observe("task completed value=unknown attempt=9223372036854775808")
	updated := newer.model.Catalog()[0]
	if old.ID != updated.ID || len(old.Fields) != 4 || len(updated.Fields) != 2 || updated.Fields[1].Type != String {
		t.Fatalf("old: %+v; updated: %+v", old, updated)
	}
	if got := initial.model.Catalog()[0]; !reflect.DeepEqual(old, got) || initial.model.Through() != 2 {
		t.Fatalf("old snapshot changed: %+v", got)
	}
	_, got, ok := newer.model.Match("task completed value=1.2 attempt=1", Predicate{})
	if !ok || got[1].Value != "1" {
		t.Fatalf("old value was lost at type widening: %+v", got)
	}
}

func TestPositionalWordsBecomeStringFields(t *testing.T) {
	for _, lines := range [][2]string{
		{"login user alice", "login user bob"},
		{"login alice succeeded attempt=1", "login bob succeeded attempt=2"},
		{"alice logged in", "bob logged in"},
	} {
		t.Run(lines[0], func(t *testing.T) {
			first := newModel().edit(1)
			first.observe(lines[0])
			if catalog := first.model.Catalog(); len(catalog) != 0 {
				t.Fatalf("singleton produced a pattern: %+v", catalog)
			}
			second := first.model.edit(2)
			second.observe(lines[1])
			catalog := second.model.Catalog()
			if len(catalog) != 1 || len(catalog[0].Fields) == 0 || catalog[0].Fields[0].Type != String {
				t.Fatalf("expected one learned pattern with a string field: %+v", catalog)
			}
			pattern, field := catalog[0].ID, catalog[0].Fields[0].ID
			pred, err := second.model.Predicate(pattern, field, "eq", "bob")
			if err != nil {
				t.Fatal(err)
			}
			if _, _, ok := second.model.Match(lines[0], pred); ok {
				t.Fatal("string equality matched alice")
			}
			id, values, ok := second.model.Match(lines[1], pred)
			if !ok || id != pattern || values[0].Value != "bob" {
				t.Fatalf("matching bob returned %q, %+v, %v", id, values, ok)
			}
			if _, _, ok := second.model.Match("logout guest carol", Predicate{}); ok {
				t.Fatal("matched a line with different anchors")
			}

			rebuilt := newModel().edit(3)
			rebuilt.observe(lines[1])
			rebuilt.observe(lines[1])
			rebuilt.observe(lines[0])
			if got := rebuilt.model.Catalog(); !reflect.DeepEqual(got, catalog) {
				t.Fatalf("different catalog after learning in reverse: %+v", got)
			}
			if _, _, ok := rebuilt.model.Match(lines[1], pred); !ok {
				t.Fatal("the earlier repeated value did not move into the generalized pattern")
			}
		})
	}
}

func TestTwoPositionalWordsVaryTogether(t *testing.T) {
	lines := [2]string{"login alice from london", "login bob from paris"}
	wantValues := [2][2]string{{"alice", "london"}, {"bob", "paris"}}
	first := newModel().edit(1)
	first.observe(lines[0])
	second := first.model.edit(2)
	second.observe(lines[1])
	if catalog := first.model.Catalog(); len(catalog) != 0 {
		t.Fatalf("earlier snapshot gained a pattern: %+v", catalog)
	}
	model := second.model
	catalog := model.Catalog()
	if len(catalog) != 1 || catalog[0].Label != "login <*> from <*>" || len(catalog[0].Fields) != 2 {
		t.Fatalf("expected a pattern with two positional fields: %+v", catalog)
	}
	pattern := catalog[0]
	if pattern.Fields[0].ID == pattern.Fields[1].ID {
		t.Fatalf("fields share an ID: %+v", pattern.Fields)
	}
	for i, field := range pattern.Fields {
		if field.Type != String {
			t.Fatalf("field %d has type %s, want string", i, field.Type)
		}
		for wantRow, values := range wantValues {
			predicate, err := model.Predicate(pattern.ID, field.ID, "eq", values[i])
			if err != nil {
				t.Fatal(err)
			}
			for row, line := range lines {
				id, fields, ok := model.Match(line, predicate)
				if row != wantRow {
					if ok {
						t.Fatalf("equality on %q matched %q", values[i], line)
					}
					continue
				}
				if !ok || id != pattern.ID || len(fields) != 2 || fields[0].Value != values[0] || fields[1].Value != values[1] {
					t.Fatalf("matching %q returned %q, %+v, %v", line, id, fields, ok)
				}
			}
		}
	}
	if _, _, ok := model.Match("logout alice from london", Predicate{}); ok {
		t.Fatal("matched a line with a different literal anchor")
	}
	rebuilt := newModel().edit(2)
	rebuilt.observe(lines[1])
	rebuilt.observe(lines[0])
	if got := rebuilt.model.Catalog(); !reflect.DeepEqual(got, catalog) {
		t.Fatalf("different catalog after learning in reverse: %+v", got)
	}
}

func TestBoundedModelKeepsLearningAfterSingletonFlood(t *testing.T) {
	edit := newModel().edit(1)
	edit.observe("existing pattern x=1")
	edit.observe("existing pattern x=2")
	for i := range 2 * maxCandidates {
		edit.observe("singleton " + string(rune(0x4e00+i)))
	}
	edit.observe("new pattern x=3")
	edit.observe("new pattern x=4")
	edit.observe(strings.Repeat("x", maxLine+1))
	edit.observe(strings.Repeat(" x", maxTokens+1))
	if got := len(edit.model.candidates); got > maxCandidates {
		t.Fatalf("candidate count %d exceeds bound", got)
	}
	if got := len(edit.model.Catalog()); got != 2 {
		t.Fatalf("catalog has %d patterns, want 2", got)
	}
	for i := range maxPatterns + 1 {
		line := fmt.Sprintf("recurring %c x=", 0x4e00+i)
		edit.observe(line + "1")
		edit.observe(line + "2")
	}
	if got := len(edit.model.Catalog()); got != maxPatterns {
		t.Fatalf("catalog has %d patterns, want %d", got, maxPatterns)
	}
}

func TestPunctuationValuesAndDispatchRows(t *testing.T) {
	for _, tc := range []struct {
		lines  []string
		values []string
	}{
		{[]string{"login user alice@example.com succeeded", "login user bob@example.net succeeded"}, []string{"alice@example.com", "bob@example.net"}},
		{[]string{"login user alice succeeded", "login user alice@example.com:443 succeeded"}, []string{"alice", "alice@example.com:443"}},
		{[]string{"login user alice succeeded", "login user alice@example.com,443 succeeded", "login user bob2@example.net:8443,realm;edge succeeded"}, []string{"alice", "alice@example.com,443", "bob2@example.net:8443,realm;edge"}},
		{[]string{"dispatch job=alpha-1 attempt=1", "dispatch job=alpha-23 attempt=23", "dispatch job=alpha-32 attempt=32"}, []string{"1", "23", "32"}},
	} {
		b := newModel().edit(uint64(len(tc.lines)))
		for _, line := range tc.lines {
			b.observe(line)
		}
		catalog := b.model.Catalog()
		if len(catalog) != 1 {
			t.Fatalf("catalog for %q: %+v", tc.lines, catalog)
		}
		for i, line := range tc.lines {
			id, fields, ok := b.model.Match(line, Predicate{})
			if !ok || id != catalog[0].ID {
				t.Fatalf("missing %q: %q %+v", line, id, fields)
			}
			found := false
			for _, f := range fields {
				if fmt.Sprint(f.Value) == tc.values[i] {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing value %q in %+v", tc.values[i], fields)
			}
		}
		if _, _, ok := b.model.Match("logout user alice@example.com succeeded", Predicate{}); ok {
			t.Fatal("matched unrelated shape")
		}
	}
}

func TestPositionalSpansKeepFieldIdentity(t *testing.T) {
	lines := []string{
		"2026-01-01 01:00:00 INFO login user alice from london succeeded attempt=-9223372036854775808 peer=192.0.2.10",
		"2026-01-01 01:00:01 INFO login user bob@example.net,443 from eu.example.net:8443,west succeeded attempt=+010 peer=192.0.2.11",
		"2026-01-01 01:00:02 INFO login user ana from uk.example.org:8080 succeeded attempt=9223372036854775807 peer=192.0.2.12",
	}
	want := [][]any{
		{"alice", "london", int64(math.MinInt64), "192.0.2.10"},
		{"bob@example.net,443", "eu.example.net:8443,west", int64(10), "192.0.2.11"},
		{"ana", "uk.example.org:8080", int64(math.MaxInt64), "192.0.2.12"},
	}
	var forward []Template
	for _, order := range [][3]int{{0, 1, 2}, {1, 0, 2}} {
		b := newModel().edit(uint64(len(lines)))
		for _, i := range order {
			b.observe(lines[i])
		}
		model := b.model
		catalog := model.Catalog()
		if len(catalog) != 1 || len(catalog[0].Fields) != 4 {
			t.Fatalf("order %v gave unexpected catalog: %+v", order, catalog)
		}
		if forward == nil {
			forward = catalog
		}
		if !reflect.DeepEqual(catalog, forward) {
			t.Fatalf("order %v changed the pattern or fields: %+v", order, catalog)
		}
		pattern := catalog[0]
		if pattern.Fields[0].Type != String || pattern.Fields[1].Type != String ||
			pattern.Fields[2].Type != Integer || pattern.Fields[2].Label != "attempt" ||
			pattern.Fields[3].Type != IPv4 || pattern.Fields[3].Label != "peer" {
			t.Fatalf("unexpected typed fields: %+v", pattern.Fields)
		}
		pred, err := model.Predicate(pattern.ID, pattern.Fields[2].ID, "eq", "10")
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range lines {
			id, fields, ok := model.Match(line, Predicate{})
			if !ok || id != pattern.ID || len(fields) != len(want[i]) {
				t.Fatalf("matching %q gave %q, %+v, %v", line, id, fields, ok)
			}
			for j, value := range fields {
				field := pattern.Fields[j]
				if value.ID != field.ID || value.Type != field.Type || value.Value != want[i][j] {
					t.Fatalf("row %d field %d gave %+v, want %+v with value %v", i, j, value, field, want[i][j])
				}
			}
			if _, _, ok := model.Match(line, pred); ok != (i == 1) {
				t.Fatalf("integer equality on row %d returned %v", i, ok)
			}
		}
		for _, neighbor := range []string{
			strings.Replace(lines[1], "bob@example.net,443", "bob@example.net: 443", 1),
			strings.Replace(lines[1], "bob@example.net,443", "bob@example.net, 443", 1),
			strings.Replace(lines[1], "bob@example.net,443", "bob@example.net=443", 1),
			strings.Replace(lines[1], "bob@example.net,443", "bob@example.net,flag=443", 1),
			strings.Replace(lines[1], "bob@example.net,443", "status:443", 1),
			strings.Replace(lines[1], "bob@example.net,443", "bob@example.net,443;west,private;edge", 1),
			strings.Replace(lines[1], "succeeded", "failed", 1),
		} {
			if _, _, ok := model.Match(neighbor, Predicate{}); ok {
				t.Fatalf("matched near-neighbor %q", neighbor)
			}
		}
	}
}
