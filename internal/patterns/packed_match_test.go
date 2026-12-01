package patterns

import (
	"context"
	"errors"
	"testing"

	"bog/internal/store"
)

func TestBindPacked(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second string
		kind          Type
		value         string
		parts         []PackedPart
		want          PackedBinding
	}{
		{
			name: "complete endpoint address after constant neighbor", kind: IPv4, value: "203.0.113.7",
			first:  "  proxy opened reserved=203.0.113.70 from=host/203.0.113.7:443\r\n",
			second: "  proxy opened reserved=203.0.113.70 from=host/192.0.2.220:443\r\n",
			parts:  packedParts("  proxy opened reserved=", "1.1.1.1", " from=host/", "1.1.1.1", ":", "1", "\r\n"),
			want:   PackedBinding{First: 1, End: 2, Valid: true},
		},
		{
			name: "case-sensitive ID across adjacent hex lanes", kind: String, value: "0xAb12Cd34fF56aB78",
			first:  "gateway dispatched id=0xAb12Cd34fF56aB78 other=0xab12cd34ff56ab78",
			second: "gateway dispatched id=0xCF09Cd34ff56ab78 other=0xab12cd34ff56ab78",
			parts:  packedParts("gateway dispatched id=0x", "a1111111", "", "a1111111", " other=0x", "a1111111", "", "a1111111", ""),
			want:   PackedBinding{First: 0, End: 2, Prefix: "0x", Valid: true},
		},
		{
			name: "string lane with literal prefix and suffix", kind: String, value: "Node7-tail",
			first:  "gateway dispatched id=Node7-tail retries=1",
			second: "gateway dispatched id=Node123-tail retries=1",
			parts:  packedParts("gateway dispatched id=Node", "1", "-tail retries=", "1", ""),
			want:   PackedBinding{First: 0, End: 1, Prefix: "Node", Suffix: "-tail", Valid: true},
		},
		{
			name: "generated identifier prefix shifts token position", kind: String, value: "1b2CD4e5",
			first:  "dispatch req_1b2CD4e5 duration=5",
			second: "dispatch req_2b3cd4e5 duration=5",
			parts:  packedParts("dispatch req_", "1aaaaaaa", " duration=", "1", ""),
			want:   PackedBinding{First: 0, End: 1, Valid: true},
		},
		{
			name: "literal token in learned positional pattern", kind: String, value: "opened",
			first:  "proxy connection opened attempt=5",
			second: "proxy connection closed attempt=5",
			parts:  packedParts("proxy connection opened attempt=", "1", ""),
			want:   PackedBinding{Prefix: "opened", Valid: true},
		},
		{
			name: "possible header depends on lane widths", kind: String, value: "0xAb12Cd34",
			first:  "2026-12-01 19:55:03 INFO worker id=0xAb12Cd34",
			second: "2026-12-02 22:15:43 INFO worker id=0xFFccCd34",
			parts:  packedParts("", "1", "-", "1", "-", "1", " ", "1", ":", "1", ":", "1", " INFO worker id=0x", "a1111111", ""),
		},
		{
			name: "possible endpoint has several address pieces", kind: IPv4, value: "203.0.113.7",
			first:  "gateway opened peer=host/203.0.113.7",
			second: "gateway opened peer=host/192.0.2.220",
			parts:  packedParts("gateway opened peer=host/", "1", ".", "1", ".", "1", ".", "1", ""),
		},
		{
			name: "different learned pattern", kind: IPv4, value: "203.0.113.7",
			first:  "gateway opened peer=203.0.113.7",
			second: "gateway opened peer=192.0.2.220",
			parts:  packedParts("gateway dropped peer=", "1.1.1.1", ""),
		},
		{
			name: "unsupported integer equality", kind: Integer, value: "15",
			first:  "gateway opened attempt=15",
			second: "gateway opened attempt=20",
			parts:  packedParts("gateway opened attempt=", "1", ""),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model, predicate := packedTestPredicate(t, tc.kind, tc.value, tc.first, tc.second)
			got, err := model.BindPacked(predicate, tc.parts, store.NewQueryWork(t.Context(), 1<<20))
			if err != nil || got != tc.want {
				t.Fatalf("BindPacked = %+v, %v, want %+v", got, err, tc.want)
			}
		})
	}
}

func TestBindPackedWorkAdmission(t *testing.T) {
	model, predicate := packedTestPredicate(t, IPv4, "203.0.113.7", "gateway peer=203.0.113.7", "gateway peer=192.0.2.220")
	if kind, ip, _ := predicate.PackedEquality(); kind != IPv4 || ip != 0xcb007107 {
		t.Fatalf("unexpected packed comparison: %v %08x", kind, ip)
	}
	parts := packedParts("gateway peer=", "1.1.1.1", "")
	if _, err := model.BindPacked(predicate, parts, store.NewQueryWork(t.Context(), 1)); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("work-limited binding returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := model.BindPacked(predicate, parts, store.NewQueryWork(ctx, 1<<20)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled binding returned %v", err)
	}
}

func packedParts(pieces ...string) []PackedPart {
	parts := make([]PackedPart, len(pieces)/2+1)
	for i := range parts[:len(parts)-1] {
		parts[i] = PackedPart{Literal: pieces[2*i], Representative: pieces[2*i+1]}
	}
	parts[len(parts)-1].Literal = pieces[len(pieces)-1]
	return parts
}

func packedTestPredicate(t *testing.T, kind Type, value, first, second string) (*Model, Predicate) {
	t.Helper()
	b := newModel().edit(2)
	b.observe(first)
	b.observe(second)
	catalog := b.model.Catalog()
	if len(catalog) != 1 || len(catalog[0].Fields) != 1 || catalog[0].Fields[0].Type != kind {
		t.Fatalf("expected one %s field, got %+v", kind, catalog)
	}
	p, err := b.model.Predicate(catalog[0].ID, catalog[0].Fields[0].ID, "eq", value)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := b.model.Match(first, p); !ok {
		t.Fatalf("fixture predicate failed to match %q", first)
	}
	return b.model, p
}
