package checkpoint

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

func packedTestRows(n int) []BlockRow {
	rows := make([]BlockRow, n)
	for i := range rows {
		line := fmt.Sprintf("café\x00 step=%04d file=blk_-%d range=%d duplicate=%d", i%250,
			uint64(9223372036854775800)+uint64(i%91), i%77, i%77)
		switch i % 22 {
		case 0:
			line = fmt.Sprintf("unrecognized %04x / %s\t\r\n", i, strings.Repeat("λ", 600))
		case 1:
			line = ""
		case 2:
			line = "字面值 with no captures\x00"
		case 3:
			line = "leading 00000000000000000000 and a literal overflow 9999999999999999999999999999"
		case 4:
			line = fmt.Sprintf("max=%d long=%d", ^uint64(0), uint64(i%9)+1000000000)
		}
		ordinal := uint64(i * 19)
		if i%2 != 0 {
			ordinal = ^ordinal
		}
		ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).Add(time.Duration(i/3) * 67891)
		rows[i] = BlockRow{Row: store.Row{TS: ts, Line: line}, Ordinal: ordinal}
	}
	rows[0].Row.TS = minBlockTime
	rows[n-1].Row.TS = maxBlockTime.Add(-time.Nanosecond)
	return rows
}

func encodePackedTest(t *testing.T, rows []BlockRow) []byte {
	t.Helper()
	n, lo, hi, err := blockBounds(rows)
	if err != nil {
		t.Fatal(err)
	}
	var enc packedEncoder
	p, err := enc.encode(t.Context(), rows, n, lo, hi)
	if err != nil || p == nil {
		t.Fatalf("pack: %d bytes, %v", len(p), err)
	}
	return p
}

func TestPackedBlockRoundTripAndSeek(t *testing.T) {
	rows := packedTestRows(4600)
	data := encodePackedTest(t, rows)
	if other := encodePackedTest(t, rows); !bytes.Equal(data, other) {
		t.Fatal("packed bytes changed between equivalent publications")
	}
	r, err := OpenBlock(data)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeBlock(rows)
	if err != nil {
		t.Fatal(err)
	}
	if r.Info.PackedRows != len(rows) || r.Info.DecodedSize != len(raw) || len(data)*2 >= len(raw) {
		t.Fatalf("packed block info %+v, encoded bytes=%d, raw bytes=%d", r.Info, len(data), len(raw))
	}
	var scratch BlockScratch
	var positions []BlockPosition
	i := 0
	err = r.Walk(t.Context(), data, &scratch, func(p BlockPosition, record BlockRecord, line []byte) error {
		want := rows[i]
		if !record.Time.Equal(want.Row.TS) || record.Ordinal != want.Ordinal || string(line) != want.Row.Line {
			t.Fatalf("walk row %d: %+v %q, want %+v", i, record, line, want)
		}
		i++
		positions = append(positions, p)
		return nil
	})
	if err != nil || i != len(rows) {
		t.Fatalf("walked %d rows: %v", i, err)
	}
	if positions[0].offset == positions[len(positions)-1].offset {
		t.Fatal("test did not cross a restart")
	}
	in := bytes.NewReader(data)
	for i := 0; i < len(rows); i += 97 {
		j := len(rows) - 1 - i
		a := r.Cursor(in, positions[i])
		b := r.Cursor(in, positions[j])
		x, err := a.Next(&scratch)
		if err != nil {
			t.Fatal(err)
		}
		y, err := b.Next(&scratch)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			cursor *BlockCursor
			record BlockRecord
			want   BlockRow
		}{{&a, x, rows[i]}, {&b, y, rows[j]}} {
			line := make([]byte, tc.record.LineBytes)
			if err := tc.cursor.ReadLine(line); err != nil || string(line) != tc.want.Row.Line ||
				!tc.record.Time.Equal(tc.want.Row.TS) || tc.record.Ordinal != tc.want.Ordinal {
				t.Fatalf("seek returned %+v %q (%v), want %+v", tc.record, line, err, tc.want)
			}
		}
	}
	cursor := r.Cursor(in, positions[150])
	metered := NewIndexedBlockScratch(store.NewQueryWork(t.Context(), 1))
	if _, err := cursor.Next(&metered); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("metered seek error = %v", err)
	}
	if err := cursor.ReadLine(nil); err == nil {
		t.Fatal("failed seek exposed a line")
	}
	decoded, err := DecodeBlock(data)
	if err != nil || !slices.Equal(decoded, rows) {
		t.Fatalf("DecodeBlock returned %d rows, err=%v", len(decoded), err)
	}
}

func TestPackedBlockRejectsCorruption(t *testing.T) {
	rows := packedTestRows(2200)
	good := encodePackedTest(t, rows)
	r, err := OpenBlock(good)
	if err != nil {
		t.Fatal(err)
	}
	at := int(r.Start().offset)
	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"wrong decoded size", func(b []byte) []byte { binary.LittleEndian.PutUint32(b[44:], uint32(r.Info.DecodedSize-1)); return b }},
		{"wrong dictionary size", func(b []byte) []byte { binary.LittleEndian.PutUint16(b[50:], 1); return b }},
		{"truncated restart", func(b []byte) []byte { return b[:len(b)-1] }},
		{"invalid restart row count", func(b []byte) []byte { binary.LittleEndian.PutUint16(b[at+4:], packedRestartRows+1); return b }},
		{"malformed restart frame", func(b []byte) []byte { b[at+restartHeaderSize] ^= 0xff; return b }},
		{"trailing encoded payload", func(b []byte) []byte { return append(b, 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.edit(bytes.Clone(good))
			sealBlock(b, packedBlockVersion, r.Info.Rows, r.Info.MinTime, r.Info.MaxTime)
			if out, err := DecodeBlock(b); err == nil || out != nil {
				t.Fatalf("accepted corruption: rows=%d err=%v", len(out), err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var scratch BlockScratch
	if err := r.Walk(ctx, good, &scratch, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled walk error = %v", err)
	}
}

func TestPackedOversizedLiteralFallsBackToRaw(t *testing.T) {
	rows := packedTestRows(40)
	rows[15].Row.Line = strings.Repeat("æ", packedRestartBytes)
	n, lo, hi, err := blockBounds(rows)
	if err != nil {
		t.Fatal(err)
	}
	var enc packedEncoder
	data, err := enc.encode(t.Context(), rows, n, lo, hi)
	if err != nil || data != nil {
		t.Fatalf("expected raw fallback, got %d packed bytes and %v", len(data), err)
	}
}
