package wal

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

func TestScanLiteralOrderedFrameSuffix(t *testing.T) {
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	start, end := base.Add(998*time.Millisecond), base.Add(999*time.Millisecond)
	const raw = " 雪\t0007 \"quoted\" "
	for _, tc := range []struct {
		name string
		edit func([]store.Row)
	}{
		{name: "exact suffix"},
		{name: "tie extends into prefix", edit: func(rows []store.Row) {
			for i := 900; i < 999; i++ {
				rows[i].TS = start
			}
		}},
		{name: "large last record", edit: func(rows []store.Row) {
			rows[999].Line = strings.Repeat("x", literalSuffixBytes)
		}},
		{name: "out of order", edit: func(rows []store.Row) {
			rows[0].TS = start
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			log := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			appendFrameSearchRows(t, log, store.Row{TS: base, Line: "preceding frame"})
			rows := literalFrameTestRows(base)
			rows[996] = store.Row{TS: start, Line: raw}
			rows[997] = rows[996]
			rows[998] = store.Row{TS: start, Line: "雪 unrelated"}
			if tc.edit != nil {
				tc.edit(rows)
			}
			var payload []byte
			for i, row := range rows {
				if i == 997 {
					// A blank record, alternate field order and offset,
					// with final newline omitted below.
					zone := time.FixedZone("offset", 3600)
					payload = fmt.Appendf(payload, "\t \r\n{\"line\":\" \\u96ea\\t0007 \\\"quoted\\\" \",\"ts\":%q}\n", row.TS.In(zone).Format(time.RFC3339Nano))
					continue
				}
				record, err := json.Marshal(row)
				if err != nil {
					t.Fatal(err)
				}
				payload = append(append(payload, record...), '\n')
			}
			if err := log.Append(payload[:len(payload)-1], rows); err != nil {
				t.Fatal(err)
			}

			check := func(capture *Capture) {
				t.Helper()
				type match struct {
					ordinal uint64
					row     store.Row
				}
				for _, q := range []struct {
					literal string
					after   *store.TailPosition
				}{
					{},
					{literal: "0007"},
					{literal: "0007", after: &store.TailPosition{Time: start, Ordinal: 997}},
				} {
					var got, want []match
					for i, row := range rows {
						ordinal := uint64(i + 1)
						if !row.TS.Before(start) && row.TS.Before(end) && strings.Contains(row.Line, q.literal) &&
							(q.after == nil || ordinal > q.after.Ordinal) {
							want = append(want, match{ordinal, row})
						}
					}
					work := store.NewQueryWork(t.Context(), 1<<20)
					err := capture.ScanLiteral(t.Context(), start, end, q.literal, q.after, work, func(ordinal uint64, row store.Row) error {
						got = append(got, match{ordinal, row})
						return nil
					})
					if err != nil || !slices.Equal(got, want) {
						t.Fatalf("literal %q after %+v: got %v, %v, want %v", q.literal, q.after, got, err, want)
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				visits := 0
				err := capture.ScanLiteral(ctx, start, end, "", nil, nil, func(uint64, store.Row) error {
					visits++
					cancel()
					return nil
				})
				if !errors.Is(err, context.Canceled) || visits != 1 {
					t.Fatalf("canceled scan visited %d rows, err=%v", visits, err)
				}
			}
			check(mustCapture(t, log))
			closeLog(t, log)
			reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
			check(mustCapture(t, reopened))
		})
	}
}

func TestLiteralSuffixFallbackReusesVerifiedFrame(t *testing.T) {
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rows := literalFrameTestRows(base)
	start := rows[len(rows)-2].TS
	first := len(rows) - 4*literalSuffixRows
	for i := first; i < len(rows)-1; i++ {
		rows[i].TS = start
		rows[i].Line += " 雪\t0007 "
	}
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	for _, row := range rows {
		if err := encoder.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := new(Log).prepareBatch(payload.Bytes(), rows, prepareOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer batch.release()
	frame := batch.frame
	data := append(batch.header[:frameHeader:frameHeader], payload.Bytes()...)

	for _, tc := range []struct {
		name   string
		budget uint64
	}{
		{name: "verified exact fallback", budget: literalSuffixWork},
		{name: "decline optional probe without fallback work", budget: literalSuffixWork - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := &suffixReadCounter{Reader: bytes.NewReader(data)}
			reader := frameRowReader{input: input}
			var got []store.Row
			work := store.NewQueryWork(t.Context(), tc.budget)
			err := reader.scanLiteral(t.Context(), &frame, start, rows[len(rows)-1].TS, work, func(ordinal uint64, row store.Row) error {
				if row.TS.Equal(start) {
					if ordinal != uint64(first+len(got)) {
						t.Fatalf("ordinal %d after %d matches", ordinal, len(got))
					}
					got = append(got, row)
				}
				return nil
			})
			if err != nil || !slices.Equal(got, rows[first:len(rows)-1]) {
				t.Fatalf("got %d matches and %v, want %d exact matches", len(got), err, len(rows)-first-1)
			}
			if input.total != len(data) || tc.budget == literalSuffixWork && input.calls != 1 {
				t.Fatalf("read %d bytes in %d calls, frame has %d bytes", input.total, input.calls, len(data))
			}
			if tc.budget == literalSuffixWork && work.CanCharge(1) {
				t.Fatal("did not charge the fallback work")
			}
		})
	}
}

func TestLiteralFrameMinimumStopsAtExclusiveEnd(t *testing.T) {
	rows := literalFrameTestRows(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC))
	rows[1].TS = rows[0].TS
	rows[1].Line = " second \t雪 "
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	for _, row := range rows {
		if err := encoder.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := new(Log).prepareBatch(payload.Bytes(), rows, prepareOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer batch.release()
	data := append(batch.header[:frameHeader:frameHeader], payload.Bytes()...)
	scan := func(data []byte) ([]store.Row, error) {
		reader := frameRowReader{input: bytes.NewReader(data)}
		var got []store.Row
		err := reader.scanLiteral(t.Context(), &batch.frame, rows[0].TS, rows[2].TS, nil, func(ordinal uint64, row store.Row) error {
			if ordinal != uint64(len(got)) {
				t.Fatalf("match ordinal %d after %d rows", ordinal, len(got))
			}
			got = append(got, row)
			return nil
		})
		return got, err
	}
	if got, err := scan(data); err != nil || !slices.Equal(got, rows[:2]) {
		t.Fatalf("minimum scan returned %d rows, err=%v", len(got), err)
	}
	data[len(data)-3] ^= 1
	if got, err := scan(data); err == nil || len(got) != 0 {
		t.Fatalf("scan omitted verification after exclusive end: %d rows, err=%v", len(got), err)
	}
}

type suffixReadCounter struct {
	*bytes.Reader
	total, calls int
}

func (r *suffixReadCounter) ReadAt(dst []byte, off int64) (int, error) {
	r.calls++
	n, err := r.Reader.ReadAt(dst, off)
	r.total += n
	return n, err
}

func TestScanLiteralSuffixVerifiesOmittedPrefix(t *testing.T) {
	log := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	appendFrameSearchRows(t, log, literalFrameTestRows(base)...)
	capture := mustCapture(t, log)
	frame := capture.lease.frames[0]
	start := base.Add(998 * time.Millisecond)
	end := start.Add(time.Millisecond)
	matches := 0
	err := capture.ScanLiteral(t.Context(), start, end, "", nil, nil, func(uint64, store.Row) error {
		matches++
		return nil
	})
	if err != nil || matches != 1 {
		t.Fatalf("warm suffix scan visited %d matches: %v", matches, err)
	}
	data := make([]byte, frame.End-frame.Start)
	if _, err := io.ReadFull(io.NewSectionReader(capture, frame.Start, int64(len(data))), data); err != nil {
		t.Fatal(err)
	}
	// Replace a byte outside the probe and recompute both disk checksums.
	at := bytes.Index(data[frameHeader:], []byte("fixture"))
	if at < 0 {
		t.Fatal("missing fixture line")
	}
	data[frameHeader+at] = 'F'
	binary.LittleEndian.PutUint32(data[8:], crc32.Checksum(data[frameHeader:], table))
	binary.LittleEndian.PutUint32(data[12:], crc32.Checksum(data[:12], table))
	if n, err := log.f.(*os.File).WriteAt(data, frame.Start); err != nil || n != len(data) {
		t.Fatalf("rewriting frame: wrote %d of %d bytes: %v", n, len(data), err)
	}
	err = capture.ScanLiteral(t.Context(), start, end, "", nil, nil, func(uint64, store.Row) error {
		t.Fatal("scan visited a row from a changed committed frame")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "differs from committed frame") {
		t.Fatalf("scan error = %v, want fingerprint mismatch", err)
	}
}

func TestLiteralFrameVerifier(t *testing.T) {
	var verifier literalFrameVerifier
	first := []byte(strings.Repeat("first fixture row\n", 5000))
	second := []byte(strings.Repeat("second fixture row\n", 5000))
	fingerprint := func(data []byte) frameFingerprint {
		return fingerprintFrame([frameHeader]byte(data), data[frameHeader:])
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"first frame", first},
		{"second frame", second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := tc.data
			probe := bytes.Clone(want)
			key := fingerprint(want)
			for range 32 {
				if !verifier.matches(key, probe) {
					t.Fatal("verification rejected the committed bytes")
				}
				probe[len(probe)-1] ^= 1
				if verifier.matches(key, probe) {
					t.Fatal("verification accepted modified bytes")
				}
				probe[len(probe)-1] ^= 1
			}
		})
	}
}

func BenchmarkLiteralFrameVerification(b *testing.B) {
	data := []byte(strings.Repeat("committed WAL fixture record\n", 5300))
	frame := Frame{fingerprint: fingerprintFrame([frameHeader]byte(data), data[frameHeader:])}
	for _, tc := range []struct {
		name    string
		matches func([]byte) bool
	}{
		{"hash", frame.fingerprint.matches},
		{"verified bytes", frame.fingerprint.matchesLiteralFrame},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			input := bytes.NewReader(data)
			scratch := make([]byte, len(data))
			if err := frame.readChecked(input, scratch, tc.matches); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				if err := frame.readChecked(input, scratch, tc.matches); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func literalFrameTestRows(base time.Time) []store.Row {
	rows := make([]store.Row, 1000)
	line := strings.Repeat("fixture ", 16)
	for i := range rows {
		rows[i] = store.Row{TS: base.Add(time.Duration(i) * time.Millisecond), Line: line}
	}
	return rows
}

func TestValidatedLiteralFrameSeek(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rows := literalFrameTestRows(base)
	tie := rows[480].TS
	for i := 470; i <= 485; i++ {
		rows[i] = store.Row{TS: tie, Line: " \"café\"\t "}
	}
	var payload []byte
	for i, row := range rows {
		if i%32 == 0 {
			payload = append(payload, '\n', '\r', '\n')
		}
		wire, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		payload = append(append(payload, wire...), '\n')
	}
	batch, err := store.DecodeBorrowedValidatedBatch(payload[:len(payload)-1])
	if err != nil {
		t.Fatal(err)
	}
	before, searchBefore := literalSeekBytes.Load(), frameSearchBytes.Load()
	if err := l.AppendValidated(batch); err != nil {
		t.Fatal(err)
	}
	capture := mustCapture(t, l)
	frame := capture.lease.frames[0]
	if frame.search == nil || len(frame.search.seek.points) == 0 {
		t.Fatal("missing validated record seek points")
	}
	wantCharge := frame.search.seek.bytes + int64(frame.search.filter.BitmapBytes())
	if got := frameSearchBytes.Load() - searchBefore; got != wantCharge {
		t.Fatalf("literal search budget charged %d bytes, want %d", got, wantCharge)
	}
	for _, tc := range []struct {
		name       string
		start, end time.Time
		after      *store.TailPosition
		first, n   int
	}{
		{"frame minimum", base, base.Add(time.Nanosecond), nil, 0, 1},
		{"tie across a sample", tie, tie.Add(time.Nanosecond), nil, 470, 16},
		{"resume tie", tie, tie.Add(time.Nanosecond), &store.TailPosition{Time: tie, Ordinal: 481}, 482, 4},
		{"frame maximum", rows[999].TS, rows[999].TS.Add(time.Nanosecond), nil, 999, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := 0
			err := capture.ScanLiteral(t.Context(), tc.start, tc.end, "", tc.after, nil, func(ord uint64, row store.Row) error {
				i := tc.first + got
				if got >= tc.n || ord != uint64(i) || row != rows[i] {
					t.Fatalf("row %d = %+v at %d", got, row, ord)
				}
				got++
				return nil
			})
			if err != nil || got != tc.n {
				t.Fatalf("visited %d rows, error = %v, want %d", got, err, tc.n)
			}
		})
	}
	// An omitted prefix must still match the committed fingerprint.
	if _, err := l.f.(*os.File).WriteAt([]byte{0}, frame.Start+frameHeader); err != nil {
		t.Fatal(err)
	}
	err = capture.ScanLiteral(t.Context(), tie, tie.Add(time.Nanosecond), "", nil, nil,
		func(uint64, store.Row) error {
			t.Fatal("visited a row from a damaged frame")
			return nil
		})
	if err == nil || !strings.Contains(err.Error(), "differs from committed frame") {
		t.Fatalf("damaged prefix error = %v", err)
	}
	if err := capture.Release(); err != nil {
		t.Fatal(err)
	}
	closeLog(t, l)
	if got := literalSeekBytes.Load(); got != before {
		t.Fatalf("seek backing = %d bytes after close, want %d", got, before)
	}
	if got := frameSearchBytes.Load(); got != searchBefore {
		t.Fatalf("literal search budget = %d bytes after close, want %d", got, searchBefore)
	}
}

func BenchmarkScanLiteralNarrowFrame(b *testing.B) {
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rows := literalFrameTestRows(base)
	var payload []byte
	for _, row := range rows {
		record, err := json.Marshal(row)
		if err != nil {
			b.Fatal(err)
		}
		payload = append(append(payload, record...), '\n')
	}
	batch, err := new(Log).prepareBatch(payload, rows, prepareOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer batch.release()
	frame := batch.frame
	data := append(batch.header[:frameHeader:frameHeader], payload...)
	start := rows[len(rows)-2].TS
	end := start.Add(time.Millisecond)
	for _, tc := range []struct {
		name string
		scan func(*frameRowReader, func(uint64, store.Row) error) error
	}{
		{"full frame", func(r *frameRowReader, visit func(uint64, store.Row) error) error {
			return r.scan(&frame, visit)
		}},
		{"bounded suffix", func(r *frameRowReader, visit func(uint64, store.Row) error) error {
			return r.scanLiteral(context.Background(), &frame, start, end, nil, visit)
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			input := bytes.NewReader(data)
			matches := 0
			for b.Loop() {
				reader := frameRowReader{input: input}
				err := tc.scan(&reader, func(_ uint64, row store.Row) error {
					if !row.TS.Before(start) && row.TS.Before(end) {
						matches++
					}
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
			}
			if matches != b.N {
				b.Fatalf("visited %d matches for %d scans", matches, b.N)
			}
		})
	}
}
