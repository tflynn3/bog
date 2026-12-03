package checkpoint

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
)

func TestArchivePackedSeekAndVerbatim(t *testing.T) {
	const count = 4200
	rows := make([]BlockRow, count)
	for i := range rows {
		line := fmt.Sprintf("service=archive instance=%03d job=%08x state=%s café", i%8, i*33013, [2]string{"finished", "retried"}[i%2])
		if i == 73 || i == 74 {
			line = " 雪\t0X00ff \"07\"\x00 "
		}
		rows[i] = BlockRow{Row: store.Row{TS: minBlockTime.Add(time.Duration(i/3) * time.Millisecond), Line: line}, Ordinal: uint64(i)}
	}
	data := encodePackedTestVersion(t, rows, archiveBlockVersion)
	block, err := OpenBlock(data)
	requirePublicationOK(t, err)
	if !block.ArchivePacked() || len(block.templates) < 3 {
		t.Fatalf("archive template count = %d", len(block.templates))
	}
	var scratch BlockScratch
	var positions []BlockPosition
	requirePublicationOK(t, block.Walk(t.Context(), data, &scratch, func(at BlockPosition, rec BlockRecord, line []byte) error {
		i := len(positions)
		if i >= len(rows) || rec.Ordinal != rows[i].Ordinal || !rec.Time.Equal(rows[i].Row.TS) || string(line) != rows[i].Row.Line {
			return fmt.Errorf("different row %d at archive position %+v", i, at)
		}
		positions = append(positions, at)
		return nil
	}))
	if len(positions) != count || positions[0].offset == positions[count-1].offset {
		t.Fatalf("archive has %d positions across the expected independent pages", len(positions))
	}
	cold := block.WithoutDictionary()
	for _, i := range []int{0, 72, 73, 74, 75, 2047, 2048, count - 1} {
		cursor := cold.Cursor(bytes.NewReader(data), positions[i])
		got, err := cursor.Next(&scratch)
		requirePublicationOK(t, err)
		line := make([]byte, got.LineBytes)
		requirePublicationOK(t, cursor.ReadLine(line))
		if got.Ordinal != rows[i].Ordinal || !got.Time.Equal(rows[i].Row.TS) || string(line) != rows[i].Row.Line {
			t.Errorf("seek at %d = %+v %q, want %+v", i, got, line, rows[i])
		}
	}
	rows[0].Row.Line = strings.Repeat("雪", packedRestartBytes/2)
	size, lo, hi, err := blockBounds(rows)
	requirePublicationOK(t, err)
	var encoder packedEncoder
	data, err = encoder.encodeVersion(t.Context(), rows, size, lo, hi, archiveBlockVersion)
	requirePublicationOK(t, err)
	if data != nil {
		t.Fatal("line exceeding a bounded value page did not request raw fallback")
	}
	raw, err := EncodeBlock(rows)
	requirePublicationOK(t, err)
	decoded, err := DecodeBlock(raw)
	requirePublicationOK(t, err)
	if len(decoded) != len(rows) || decoded[0] != rows[0] {
		t.Fatal("verbatim fallback lost the oversized line")
	}
}

func TestArchiveTemplateReferences(t *testing.T) {
	templates := []packedTemplate{{}, {shape: "ångström first"}}
	for _, tc := range []struct {
		name   string
		wire   []byte
		budget int
		want   string
	}{
		{"literal", []byte{0, 3, 'r', 'a', 'w'}, 3, "raw"},
		{"shared prefix", []byte{1, 2, 1, 'x'}, 3, "åx"},
		{"self reference", []byte{2, 2, 1, 'x'}, 99, ""},
		{"zero prefix", []byte{1, 0, 1, 'x'}, 99, ""},
		{"prefix outside template", []byte{1, 99, 0}, 99, ""},
		{"truncated suffix", []byte{1, 2, 2, 'x'}, 99, ""},
		{"expanded length limit", []byte{1, 2, 1, 'x'}, 2, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shape, rest, ok := readArchiveTemplate(tc.wire, templates, tc.budget)
			if ok != (tc.want != "") || shape != tc.want || len(rest) != 0 {
				t.Fatalf("decoded %q, remainder %x, valid %t", shape, rest, ok)
			}
		})
	}
}
