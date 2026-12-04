package store

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestValidatedBatchSpacedRowsOwnTheirDecodedText(t *testing.T) {
	for _, tc := range []struct {
		name, record, line string
	}{
		{"spaced", `{"ts": "2026-01-02T00:00:00.123Z", "line": "ssh café"}`, "ssh café"},
		{"reordered and escaped", `{"line": "a\\b \"q\"\uD83D\uDE00", "ts": "2026-01-02T01:00:00.123+01:00"}`, "a\\b \"q\"😀"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rows = 1000
			payload := []byte(strings.Repeat(tc.record+"\r\n\n", rows))
			batch, err := DecodeValidatedBatch(payload)
			if err != nil {
				t.Fatal(err)
			}
			clear(payload)
			got := batch.Rows()
			want := Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 123_000_000, time.UTC), Line: tc.line}
			if len(got) != rows {
				t.Fatalf("decoded %d rows, want %d", len(got), rows)
			}
			for i, row := range got {
				if row != want {
					t.Fatalf("row %d = %+v, want %+v", i, row, want)
				}
			}
		})
	}
}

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
	var offsets []int
	var records []string
	if err := VisitDecodedRecords([]byte(input), func(got Row, offset int, raw []byte) error {
		if got != row {
			t.Errorf("decoded record at %d = %+v, want %+v", offset, got, row)
		}
		offsets = append(offsets, offset)
		records = append(records, string(raw))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(offsets, []int{1, strings.LastIndex(input, line)}) ||
		!slices.Equal(records, []string{" " + line + "\r", line}) || batch.RecordCount() != len(records) {
		t.Fatalf("record positions = %v, bytes = %q", offsets, records)
	}
	for i, want := range records {
		offset, raw := batch.Record(i)
		if offset != offsets[i] || string(raw) != want || len(raw) != cap(raw) {
			t.Fatalf("record %d = %d, %q, cap %d, want %d, %q", i, offset, raw, cap(raw), offsets[i], want)
		}
	}
}

func TestBorrowedBatchRowsSurviveBufferReuse(t *testing.T) {
	const record = `{"ts":"2026-01-02T00:00:00Z","line":"borrowed \"line\""}`
	const count = 1500
	payload := TakeBatchBuffer(count * (len(record) + 1))
	for offset := 0; offset < len(payload); offset += len(record) + 1 {
		copy(payload[offset:], record+"\n")
	}
	batch, err := DecodeBorrowedValidatedBatch(payload)
	if err != nil {
		PutBatchBuffer(payload)
		t.Fatal(err)
	}
	_, rows := batch.Borrow()
	clear(payload)
	PutBatchBuffer(payload)
	want := Row{TS: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), Line: "borrowed \"line\""}
	if len(rows) != count || slices.ContainsFunc(rows, func(row Row) bool { return row != want }) {
		t.Fatal("reusing the request body changed its decoded rows")
	}
}

func TestOwnedBatchChargesSharedBodyAndDecodedEscapes(t *testing.T) {
	const plain = `{"ts":"2026-01-02T00:00:00Z","line":"ssh café"}`
	const escaped = `{"ts":"2026-01-02T00:00:00Z","line":"a\tb"}`
	input := plain + "\n\n" + escaped + "\n"
	payload := make([]byte, len(input), len(input)+17)
	copy(payload, input)
	wantBytes := cap(payload) + len("a\tb")
	batch, err := DecodeOwnedValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	if got := batch.RetainedTextBytes(); got != wantBytes {
		t.Fatalf("retained text bytes = %d, want %d", got, wantBytes)
	}
	rows := batch.Rows()
	clear(batch.Payload())
	if len(rows) != 2 || rows[0].Line != "ssh café" || rows[1].Line != "a\tb" {
		t.Fatalf("decoded rows = %+v", rows)
	}
}

func TestValidatedBatchBounds(t *testing.T) {
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	const first = `{"ts":"2026-01-02T00:00:00Z","line":"é"}`
	const tied = `{"ts":"2026-01-02T01:00:00+01:00","line":"abc"}`
	const later = `{"ts":"2026-01-02T00:00:01Z","line":""}`
	for _, tc := range []struct {
		input   string
		ordered bool
	}{
		{first + "\n\r\n" + tied + "\n" + later, true},
		{later + "\n" + first + "\n" + tied, false},
	} {
		batch, err := DecodeValidatedBatch([]byte(tc.input))
		if err != nil {
			t.Fatal(err)
		}
		want := BatchBounds{
			MinTime: start, MaxTime: start.Add(time.Second),
			LineBytes: 5, MaxLineBytes: 3, Ordered: tc.ordered,
		}
		if got := batch.Bounds(); got != want {
			t.Errorf("batch bounds = %+v, want %+v", got, want)
		}
	}
}

func TestBatchClockMatchesTimestampValidation(t *testing.T) {
	var clock batchClock
	for _, ts := range []string{
		"2026-01-02T00:00:00Z",
		"2026-01-02T00:00:00.000Z",
		"2026-01-02T00:00:00.000000001Z",
		"2026-01-02T00:00:00.9Z",
		"2026-01-02T00:00:00.Z",
		"2026-01-02T00:00:00.0010000000Z",
		"2026-01-02T00:00:00,12Z",
		"2026-01-02T00:00:00.01xZ",
		"2026-01-02T00:00:00.123456789-23:59",
		"2026-01-02T00:00:00.001+24:00",
		"9999-12-31T23:59:59.999999998Z",
		"9999-12-31T23:59:59.999999999Z",
		"0001-01-01T00:00:00.001Z",
		"0001-01-01T00:00:00Z",
		"2026-01-02T00:00:00.000123Z",
	} {
		want, wantErr := checkedTime(ts)
		got, err := clock.parse(ts)
		if got != want || (wantErr == nil) != (err == nil) {
			t.Errorf("parse(%q) = %v, %v, want %v, %v", ts, got, err, want, wantErr)
		}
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
