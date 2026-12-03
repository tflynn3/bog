package store

import (
	"reflect"
	"strings"
	"testing"
)

func TestDecodeSpacedIngest(t *testing.T) {
	const stamp = `"2026-01-02T00:00:00.100Z"`
	for _, tc := range []struct {
		name, ts, raw, line string
		invalid             bool
	}{
		{name: "plain", ts: stamp, raw: `"plain text"`, line: "plain text"},
		{name: "empty", ts: stamp, raw: `""`},
		{name: "quoted paths", ts: stamp, raw: `"GET \"/雪\" C:\\tmp\\file"`, line: "GET \"/雪\" C:\\tmp\\file"},
		{name: "quotes and Unicode", ts: stamp, raw: `"GET \"/雪\"\n"`, line: "GET \"/雪\"\n"},
		{name: "all escapes", ts: stamp, raw: `"\\\"\/\b\f\n\r\t\u2028"`, line: "\\\"/\b\f\n\r\t\u2028"},
		{name: "invalid escape", ts: stamp, raw: `"invalid\\\"\q"`, invalid: true},
		{name: "escaped timestamp", ts: `"2026-01-02T00:00:00.100\u005a"`, raw: `"fallback"`, line: "fallback"},
		{name: "unpaired surrogate", ts: stamp, raw: `"\uD800"`, invalid: true},
		{name: "duplicate field", ts: stamp, raw: `"first", "line": "second"`, invalid: true},
		{name: "trailing data", ts: stamp, raw: `"value"} {"line": "extra"`, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := `{"ts": ` + tc.ts + `, "line": ` + tc.raw + "}\n"
			rows, err := DecodeIngest([]byte(input))
			if tc.invalid {
				if err == nil || rows != nil {
					t.Fatalf("invalid row accepted: %v %v", rows, err)
				}
				return
			}
			wantTS, errTS := ParseTime(stamp[1 : len(stamp)-1])
			if err != nil || errTS != nil || len(rows) != 1 || rows[0] != (Row{TS: wantTS, Line: tc.line}) {
				t.Fatalf("ingest = %v %v, want %s and %q", rows, err, wantTS, tc.line)
			}
		})
	}
}

func TestDecodeIngestCachedUTCTimestamp(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		valid               bool
	}{
		{"same second", "2026-01-02T00:00:00Z", "2026-01-02T00:00:00.999999999Z", true},
		{"last usable fraction", "9999-12-31T23:59:59Z", "9999-12-31T23:59:59.999999998Z", true},
		{"reserved endpoint", "9999-12-31T23:59:59Z", "9999-12-31T23:59:59.999999999Z", false},
		{"escape", "2026-01-02T00:00:00Z", `2026-01-02T00:00:00.1\u005a`, true},
		{"control byte", "2026-01-02T00:00:00Z", "2026-01-02T00:00:00.1\tZ", false},
		{"nondigit", "2026-01-02T00:00:00Z", "2026-01-02T00:00:00.1QZ", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rowEnd = `","line":"original"}` + "\n"
			input := []byte(wireTimestamp + tc.first + rowEnd + wireTimestamp + tc.second + rowEnd)
			got, err := DecodeIngest(input)
			want, referenceErr := DecodeIngest([]byte(wireTimestamp + tc.second + rowEnd))
			if !tc.valid {
				if err == nil || referenceErr == nil || !strings.HasPrefix(err.Error(), "line 2:") {
					t.Fatalf("batch error = %v, isolated error = %v", err, referenceErr)
				}
				return
			}
			if err != nil || referenceErr != nil || len(got) != 2 || len(want) != 1 || got[1] != want[0] {
				t.Fatalf("batch = %v (%v), isolated = %v (%v)", got, err, want, referenceErr)
			}
		})
	}
}

func TestDecodeIngestSurrogateCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name, value, line string
		strict            bool
	}{
		{"literal replacement rune", `"�"`, "�", true},
		{"escaped replacement rune", `"\uFFFD"`, "�", true},
		{"surrogate pair", `"\uD83d\uDe03"`, "😃", true},
		{"pair endpoints", `"\uD800\uDC00\uDBFF\uDFFF"`, "\U00010000\U0010ffff", true},
		{"escaped backslash", `"\\uD800"`, `\uD800`, true},
		{"unpaired high at end", `"\uD800"`, "�", false},
		{"unpaired low", `"a\uDC00b"`, "a�b", false},
		{"reversed pair", `"\uDC00\uD800"`, "��", false},
		{"high followed by regular escape", `"\uD800\u0061"`, "�a", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte("\n\t\r\n" + `{"t\u0073":"2025-01-01T00:00:00Z","line":` + tc.value + "}")
			historical, err := Decode(data)
			if err != nil || len(historical) != 1 || historical[0].Line != tc.line {
				t.Fatalf("historical decode: rows=%v err=%v", historical, err)
			}
			strict, err := DecodeIngest(data)
			if tc.strict {
				if err != nil || !reflect.DeepEqual(strict, historical) {
					t.Fatalf("strict decode: rows=%v err=%v", strict, err)
				}
			} else if strict != nil || err == nil || err.Error() != "line 3: unpaired Unicode surrogate escape" {
				t.Fatalf("strict rejection: rows=%v err=%v", strict, err)
			}
		})
	}
}

func TestDecodeIngestReportsFirstInvalidPhysicalLine(t *testing.T) {
	data := []byte("\n" + `{"ts":"2025-01-01T00:00:00Z","line":"first"}` + "\r\n \n{}\n\xff")
	rows, err := DecodeIngest(data)
	if rows != nil || err == nil || err.Error() != "line 4: missing ts field" {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	rows, err = DecodeIngest([]byte(strings.Repeat("\n", MaxBatch+1)))
	if rows != nil || err == nil || err.Error() != "batch too large" {
		t.Fatalf("over limit: rows=%v err=%v", rows, err)
	}
}
