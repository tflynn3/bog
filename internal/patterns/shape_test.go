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

func TestHTTPRouteShape(t *testing.T) {
	for _, tc := range []struct {
		name, a, b string
		same       bool
	}{
		{"path and query captures", "GET /checkout/123/café?a=x&b=2 HTTP/1.1", "GET /checkout/raw?cart=x+y HTTP/2.0", true},
		{"empty suffix", "GET /checkout/ HTTP/1.1", "GET /checkout/one HTTP/1.1", true},
		{"distinct routes", "GET /checkout/123 HTTP/1.1", "GET /catalog/123 HTTP/1.1", false},
		{"non-HTTP paths", "open /checkout/123", "open /catalog/123", true},
		{"network endpoints", "connect host1/192.0.2.1:80", "connect host2/192.0.2.2:443", true},
		{"different methods", "GET /checkout/123", "POST /checkout/123", false},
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
			if (a == b) != tc.same {
				t.Fatalf("shape equality = %t, want %t", a == b, tc.same)
			}
		})
	}
	line := `192.0.2.1 - - [02/Jan/2026:00:01:00 +0000] "GET /checkout/secret?a=hidden HTTP/1.1" 503 81`
	got, err := DescribeShape(line, nil)
	if err != nil || !strings.Contains(got, "GET /checkout/ <*>") || strings.Contains(got, "secret") || strings.Contains(got, "hidden") {
		t.Fatalf("HTTP label = %q, err = %v", got, err)
	}
	var scratch [maxTokens]token
	tokens, ok := tokenize("GET /checkout/secret HTTP/1.1", &scratch)
	if !ok || len(tokens) != 3 || !tokens[1].capture || tokens[1].text != "/checkout/secret" {
		t.Fatalf("learned path token changed: %v", tokens)
	}
}
