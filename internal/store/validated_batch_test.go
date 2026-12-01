package store

import (
	"bytes"
	"slices"
	"testing"
	"time"
)

func TestValidatedBatchOwnsPayloadAndRows(t *testing.T) {
	const line = `{"l\u0069ne":" \"quote\"\\path\uD83D\uDE00\r\n ","ts":"2026-01-02T01:02:03.000000004+01:00"}`
	const input = "\n " + line + "\r\n \t\n" + line
	source := []byte(input)
	batch, err := DecodeValidatedBatch(source)
	if err != nil {
		t.Fatal(err)
	}
	clear(source)
	clear(batch.Payload())
	clear(batch.Rows())
	row := Row{TS: time.Date(2026, 1, 2, 0, 2, 3, 4, time.UTC), Line: " \"quote\"\\path😀\r\n "}
	if !bytes.Equal(batch.Payload(), []byte(input)) || !slices.Equal(batch.Rows(), []Row{row, row}) {
		t.Fatalf("batch changed: payload %q, rows %+v", batch.Payload(), batch.Rows())
	}
}

func TestIngestDecodeKeepsReplayCompatibility(t *testing.T) {
	const input = "\n" + `{"ts":"2026-01-02T00:00:00Z","line":"\uD803"}`
	if _, err := DecodeValidatedBatch([]byte(input)); err == nil || err.Error() != "line 2: unpaired Unicode surrogate escape" {
		t.Fatalf("validated ingest error = %v", err)
	}
	rows, err := Decode([]byte(input))
	if err != nil || len(rows) != 1 || rows[0].Line != "\uFFFD" {
		t.Fatalf("legacy replay = %v, %v", rows, err)
	}
}

func TestTimestampSpelling(t *testing.T) {
	for _, tc := range []struct {
		input string
		valid bool
	}{
		{"2026-01-02T00:00:00Z", true},
		{"2026-01-02T00:00:00.1Z", true},
		{"2026-01-02T00:00:00.123456789-23:59", true},
		{"2026-01-02T00:00:00.1234567890Z", false},
		{"2026-01-02T00:00:00,Z", false},
		{"2026-01-02T00:00:00,1Z", false},
		{"2026-01-02T00:00:00.Z", false},
		{"2026-01-02T00:00:00.", false},
		{"2026-01-02T0:00:00Z", false},
		{"2026-01-02t00:00:00z", false},
		{"2026-01-02T00:00:00+24:00", false},
		{"2026-01-02T00:00:00+23:60", false},
		{"0001-01-01T00:00:00+00:01", false},
	} {
		t.Run(tc.input, func(t *testing.T) {
			_, err := ParseTime(tc.input)
			if (err == nil) != tc.valid {
				t.Fatalf("ParseTime(%q) error = %v, valid = %t", tc.input, err, tc.valid)
			}
		})
	}
}
