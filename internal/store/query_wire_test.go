package store

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCompactQueryWireMatchesStandardEncoding(t *testing.T) {
	input := []byte(`{"ts":"2026-01-02T00:00:01.000Z","line":"first"}` + "\n" +
		" \t" + `{ "ts" : "2026-01-02T00:00:01.12300Z", "line": "quote \" and \\ backslash\r\n" }` + "\r\n" +
		`{"ts":"2026-01-02T00:00:01Z","line":""}` + "\n")
	rows, err := Decode(input)
	if err != nil {
		t.Fatal(err)
	}
	var expected bytes.Buffer
	for _, row := range rows {
		if err := json.NewEncoder(&expected).Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	wire, ok, err := CompactQueryWire(input, len(rows), nil)
	if err != nil || !ok || !bytes.Equal(wire, expected.Bytes()) {
		t.Fatalf("got %q, %t, %v; want %q", wire, ok, err, expected.Bytes())
	}
}

func TestCompactWireRefusesAlternateEncodings(t *testing.T) {
	for _, input := range []string{
		`{"ts":"2026-01-02T01:00:00+01:00","line":"timezone"}`,
		`{"line":"first","ts":"2026-01-02T00:00:00Z"}`,
		`{"ts":"2026-01-02T00:00:00Z","line":"<tag>"}`,
		`{"ts":"2026-01-02T00:00:00Z","line":"\u0020"}`,
		`{"ts":"2026-01-02T00:00:00Z","line":"雪"}`,
	} {
		wire, ok, err := CompactQueryWire([]byte(input+"\n"), 1, nil)
		if err != nil || ok || wire != nil {
			t.Fatalf("unexpected fast-path encoding for %s: %q, %t, %v", input, wire, ok, err)
		}
	}
}
