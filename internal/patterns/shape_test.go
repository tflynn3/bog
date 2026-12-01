package patterns

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"bog/internal/store"
)

func TestIdentifyShape(t *testing.T) {
	for _, tc := range []struct {
		name, a, b string
		same       bool
	}{
		{"capture slots", "cache shard=west retry 5", "cache shard=east retry 9", true},
		{"transport envelope", "2026-01-02 00:00:00 INFO [a] cache retry 5", "2026-01-03 01:00:00 WARN [b] cache retry 9", true},
		{"case-sensitive literals", "Cache retry 5", "cache retry 5", false},
		{"structural tokens", "cache shard=west retry 5", "cache shard:west retry 9", false},
		{"distinct long literals", strings.Repeat("a", maxLine+1), strings.Repeat("a", maxLine+2), false},
		{"identical over-token line", strings.Repeat("word ", maxTokens+1), strings.Repeat("word ", maxTokens+1), true},
		{"distinct blank lines", "", " ", false},
		{"truncated labels do not merge", strings.Repeat("constant ", 25) + "head", strings.Repeat("constant ", 25) + "tail", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := IdentifyShape(tc.a, nil)
			if err != nil {
				t.Fatal(err)
			}
			b, err := IdentifyShape(tc.b, nil)
			if err != nil {
				t.Fatal(err)
			}
			if (a == b) != tc.same || (a.Compare(b) == 0) != tc.same || a.Compare(b) != -b.Compare(a) {
				t.Fatal("shape equality and ordering disagree with the expected identity")
			}
		})
	}
}

func TestDescribeShape(t *testing.T) {
	got, err := DescribeShape("cache shard=west retry 5", nil)
	if err != nil || got != "cache shard = <*> retry <*>" {
		t.Fatalf("label = %q, err = %v", got, err)
	}
	got, err = DescribeShape(strings.Repeat("界界", maxLine), nil)
	if err != nil || len(got) > MaxShapeLabelBytes || !utf8.ValidString(got) || !strings.HasSuffix(got, "…") {
		t.Fatalf("fallback label = %q, err = %v", got, err)
	}
	for _, line := range []string{"cache 5", strings.Repeat("a", maxLine+1)} {
		if _, err := IdentifyShape(line, store.NewQueryWork(t.Context(), 1)); !errors.Is(err, store.ErrQueryWorkExhausted) {
			t.Fatalf("identify budget error = %v", err)
		}
		if _, err := DescribeShape(line, store.NewQueryWork(t.Context(), 1)); !errors.Is(err, store.ErrQueryWorkExhausted) {
			t.Fatalf("describe budget error = %v", err)
		}
	}
}
