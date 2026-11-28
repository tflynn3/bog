package checkpoint

import (
	"bytes"
	"compress/flate"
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

func dictionaryFixture(count int) []BlockRow {
	start := time.Date(2025, 1, 1, 0, 0, 0, 998999321, time.UTC)
	rows := make([]BlockRow, count)
	for i := range rows {
		ts := start.Add(time.Duration(i/2) * time.Millisecond)
		rows[i] = BlockRow{
			Row:     store.Row{TS: ts, Line: fmt.Sprintf("値 [%s] sshd: req=%08x|%s\n\x00", ts.Format(millisecondLayout), i, strings.Repeat("α", 31))},
			Ordinal: uint64(i),
		}
	}
	return rows
}

func encodeDictionaryFixture(t testing.TB, rows []BlockRow) []byte {
	t.Helper()
	size, lo, hi, err := blockBounds(rows)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var encoder dictionaryEncoder
	n, err := encoder.measure(ctx, rows, size)
	if err != nil || n == 0 {
		t.Fatalf("dictionary sizing failed: %v", err)
	}
	b := make([]byte, n)
	if err := encoder.write(ctx, rows, size, lo, hi, b); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDictionaryRoundTripAndSeek(t *testing.T) {
	t.Parallel()
	rows := dictionaryFixture(1250)
	rows[0] = BlockRow{Row: store.Row{TS: minBlockTime}, Ordinal: ^uint64(0)}
	rows[1].Row = rows[2].Row // Tie timestamps, including an identical line.
	rows[3].Row.Line = "2025-01-01T00:00:00+00:00, noncanonical text"
	rows[17].Ordinal = 1 << 63
	rows[18].Row.TS = maxBlockTime.Add(-time.Nanosecond) // Full supported range.
	data := encodeDictionaryFixture(t, rows)
	if again := encodeDictionaryFixture(t, rows); !bytes.Equal(again, data) {
		t.Fatal("dictionary encoding is nondeterministic")
	}
	v1, err := EncodeBlock(rows)
	if err != nil {
		t.Fatal(err)
	}
	block, err := OpenBlock(data)
	if err != nil || block.Info.DecodedSize != len(v1) || block.Info.DictionaryRows != len(rows) {
		t.Fatalf("block info = %+v, %v", block.Info, err)
	}
	decoded, err := DecodeBlock(data)
	if err != nil || !slices.Equal(decoded, rows) {
		t.Fatalf("round trip of %d rows failed: %v", len(decoded), err)
	}
	positions := make([]BlockPosition, 0, len(rows))
	var scratch BlockScratch
	err = block.Walk(t.Context(), data, &scratch, func(pos BlockPosition, _ BlockRecord, _ []byte) error {
		positions = append(positions, pos)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{0, 1, 17, 18, 249, 256, 511, 1024, len(rows) - 1} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			cur := block.Cursor(bytes.NewReader(data), positions[i])
			var scratch BlockScratch
			for j := i; j < min(i+20, len(rows)); j++ {
				got, err := cur.Next(&scratch)
				if err != nil {
					t.Fatal(err)
				}
				line := make([]byte, got.LineBytes)
				if err := cur.ReadLine(line); err != nil {
					t.Fatal(err)
				}
				if got.Time != rows[j].Row.TS || got.Ordinal != rows[j].Ordinal || string(line) != rows[j].Row.Line {
					t.Fatalf("row %d = %+v %q, want %+v", j, got, line, rows[j])
				}
			}
		})
	}
}

func TestDictionaryRawFallback(t *testing.T) {
	t.Parallel()
	for name, rows := range map[string][]BlockRow{
		"small block overhead": {{Row: store.Row{TS: minBlockTime, Line: "x"}}},
		"row exceeds restart":  {{Row: store.Row{TS: minBlockTime, Line: strings.Repeat("x", restartBytes+1)}}},
	} {
		t.Run(name, func(t *testing.T) {
			size, _, _, err := blockBounds(rows)
			requirePublicationOK(t, err)
			var encoder dictionaryEncoder
			n, err := encoder.measure(t.Context(), rows, size)
			if err != nil || n != 0 {
				t.Fatalf("wanted raw fallback, got %d dictionary bytes, %v", n, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rows := dictionaryFixture(256)
	size, _, _, err := blockBounds(rows)
	requirePublicationOK(t, err)
	var encoder dictionaryEncoder
	if n, err := encoder.measure(ctx, rows, size); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled encode = %d bytes, %v", n, err)
	}
}

func TestDictionaryBalancesShortFinalRestart(t *testing.T) {
	t.Parallel()
	rows := dictionaryFixture(restartRows + 1)
	for i := range rows {
		rows[i].Row.Line = "checkout status=200"
	}
	rows[len(rows)-1].Row.Line = "V{0kY7P[_#qC:!*1FgRl"
	data := encodeDictionaryFixture(t, rows)
	got, err := DecodeBlock(data)
	if err != nil || !slices.Equal(got, rows) {
		t.Fatalf("round trip of %d rows failed: %v", len(got), err)
	}
}

func TestDictionaryRejectsMalformedRestarts(t *testing.T) {
	t.Parallel()
	b := encodeDictionaryFixture(t, dictionaryFixture(500))
	block, err := OpenBlock(b)
	if err != nil {
		t.Fatal(err)
	}
	at := int(block.Start().offset)
	u16 := binary.LittleEndian.PutUint16
	u32 := binary.LittleEndian.PutUint32
	for _, tc := range []struct {
		name   string
		change func([]byte) []byte
	}{
		{"bad dictionary length", func(b []byte) []byte { u16(b[48:50], maxDictionaryBytes+1); return b }},
		{"decoded block too large", func(b []byte) []byte { u32(b[44:48], MaxBlockSize+1); return b }},
		{"decoded block length mismatch", func(b []byte) []byte { u32(b[44:48], uint32(block.Info.DecodedSize-1)); return b }},
		{"encoded restart too large", func(b []byte) []byte { u16(b[at:], maxEncodedRestart+1); return b }},
		{"decoded restart too large", func(b []byte) []byte { u16(b[at+2:], restartBytes+1); return b }},
		{"restart expansion mismatch", func(b []byte) []byte { u16(b[at+2:], restartBytes); return b }},
		{"restart row count mismatch", func(b []byte) []byte { u16(b[at+4:], 1); return b }},
		{"too few block rows", func(b []byte) []byte { return b }},
		{"truncated restart", func(b []byte) []byte { return b[:len(b)-1] }},
		{"trailing compressed byte", func(b []byte) []byte {
			n := binary.LittleEndian.Uint16(b[at:])
			u16(b[at:], n+1)
			return b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edit := tc.change(bytes.Clone(b))
			count := block.Info.Rows
			if tc.name == "too few block rows" {
				count--
			}
			sealBlock(edit, dictionaryBlockVersion, count, block.Info.MinTime, block.Info.MaxTime)
			if rows, err := DecodeBlock(edit); err == nil || rows != nil {
				t.Fatalf("accepted %s: %d rows, %v", tc.name, len(rows), err)
			}
		})
	}

	for _, tc := range []struct {
		name      string
		sec, nano int64
		stamp     uint64
		line      string
	}{
		{"invalid decoded UTF-8", 0, 0, 0, "\xff" + strings.Repeat("x", 100)},
		{"timestamp reference out of bounds", 0, 0, 103, strings.Repeat("x", 100)},
		{"invalid nanos", 0, -1, 0, strings.Repeat("x", 100)},
		{"invalid seconds", -1 << 63, 0, 0, strings.Repeat("x", 100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Recompress the first restart so its DEFLATE stream and CRCs are valid.
			raw := binary.AppendVarint(nil, tc.sec)
			raw = binary.AppendVarint(raw, tc.nano)
			raw = append(raw, 0)
			raw = binary.AppendUvarint(raw, tc.stamp)
			raw = binary.AppendUvarint(raw, uint64(len(tc.line)))
			raw = append(raw, tc.line...)
			edit := bytes.NewBuffer(bytes.Clone(b[:at+restartHeaderSize]))
			writer, err := flate.NewWriterDict(edit, flate.DefaultCompression, block.dictionary)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Write(raw); err != nil {
				t.Fatal(errors.Join(err, writer.Close()))
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			h := edit.Bytes()[at:]
			u16(h, uint16(len(h)-restartHeaderSize))
			u16(h[2:], uint16(len(raw)))
			u16(h[4:], 1)
			sealBlock(edit.Bytes(), dictionaryBlockVersion, 1, time.Unix(0, 0), time.Unix(0, 0))
			if rows, err := DecodeBlock(edit.Bytes()); err == nil || rows != nil {
				t.Fatalf("accepted %s: %d rows, %v", tc.name, len(rows), err)
			}
		})
	}
}

func TestDictionaryMergeUsesDecodedCapacityAndEncodedStaging(t *testing.T) {
	_, legacy, _ := capturedPublicationFixture(t)
	p := legacy.publication()
	p.dictionary = true
	budget := NewBudget(Limits{StagingBytes: MaxBlockSize})
	p.stage = &stagingAccount{budget: budget}
	defer p.stage.settle()
	requirePublicationOK(t, legacy.root.Mkdir(stageDir, 0700))
	defer func() { requirePublicationOK(t, p.clearStaging()) }()
	a := publicationAttempt{pub: p, ctx: t.Context()}

	raw := dictionaryFixture(1)
	big := dictionaryFixture(30000)
	suffix := dictionaryFixture(6500)
	for i := range big {
		big[i].Ordinal += uint64(len(raw))
	}
	for i := range suffix {
		suffix[i].Ordinal += uint64(len(raw) + len(big))
	}
	v1, err := EncodeBlock(raw)
	requirePublicationOK(t, err)
	v2 := encodeDictionaryFixture(t, big)
	decoded, _, _, err := blockBounds(big)
	requirePublicationOK(t, err)
	v1Meta := Segment{Name: segmentPrefix + strings.Repeat("0", 32), Size: int64(len(v1)), SHA256: digest(v1)}
	v2Meta := Segment{Name: segmentPrefix + strings.Repeat("1", 32), Size: int64(len(v2)), SHA256: digest(v2), DecodedSize: int64(decoded)}
	requirePublicationOK(t, p.writeNew(v1Meta.Name, v1))
	requirePublicationOK(t, p.writeNew(v2Meta.Name, v2))
	builder := segmentBuilder{attempt: &a, old: []Segment{v1Meta, v2Meta}, oldOrdinal: uint64(len(raw) + len(big))}
	for i := 2; i < MaxSegments; i++ {
		builder.old = append(builder.old, Segment{Name: fmt.Sprintf("%s%032x", segmentPrefix, i), Size: MaxBlockSize})
	}
	suffixSize, _, _, err := blockBounds(suffix)
	requirePublicationOK(t, err)
	if int(v2Meta.Size)+len(v1)+suffixSize > MaxBlockSize || decoded+suffixSize-blockHeaderSize <= MaxBlockSize {
		t.Fatal("fixture does not distinguish encoded and decoded packing")
	}
	requirePublicationOK(t, builder.flush(suffix, suffixSize-blockHeaderSize))
	if len(a.files) != 1 || builder.replacedCount != 1 || !builder.replaced[0] || builder.replaced[1] {
		t.Fatal("merge fit an original that exceeds decoded room")
	}
	file := a.files[0]
	if file.decodedSize == 0 || file.reusableRoom() != MaxBlockSize-int(file.decodedSize) ||
		budget.Usage().InUse[StagingBytes] != uint64(file.Size) {
		t.Fatalf("inconsistent merge charges: %+v, %+v", file, budget.Usage())
	}

	next := uint64(len(raw) + len(big) + len(suffix))
	got, err := a.readStaged(0, next)
	requirePublicationOK(t, err)
	want := slices.Concat(raw, suffix)
	slices.SortFunc(want, compareMergeRows)
	if !slices.Equal(got, want) {
		t.Fatal("staged merge changed row order or bytes")
	}
	newRows := dictionaryFixture(100)
	for i := range newRows {
		newRows[i].Ordinal += next
	}
	want = append(want, newRows...)
	slices.SortFunc(want, compareMergeRows)
	requirePublicationOK(t, a.replaceBlock(0, want))
	replacement := a.files[0]
	if !replacement.rewritten || replacement.reusableRoom() != 0 ||
		budget.Usage().InUse[StagingBytes] != uint64(replacement.Size) ||
		budget.Usage().Peak[StagingBytes] != uint64(file.Size+replacement.Size) {
		t.Fatalf("compressed staging reuse leaked a reservation: %+v, %+v", replacement, budget.Usage())
	}
	got, err = a.readStaged(0, next+uint64(len(newRows)))
	requirePublicationOK(t, err)
	if !slices.Equal(got, want) {
		t.Fatal("staged replacement changed row order or bytes")
	}
}

func TestDictionaryStagingAdmissionAtEncodedLimit(t *testing.T) {
	rows := dictionaryFixture(400)
	encodedSize := uint64(len(encodeDictionaryFixture(t, rows)))
	for _, limit := range []uint64{encodedSize - 1, encodedSize} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			_, legacy, _ := capturedPublicationFixture(t)
			p := legacy.publication()
			p.dictionary = true
			budget := NewBudget(Limits{StagingBytes: limit})
			p.stage = &stagingAccount{budget: budget}
			defer p.stage.settle()
			requirePublicationOK(t, legacy.root.Mkdir(stageDir, 0700))
			defer func() { requirePublicationOK(t, p.clearStaging()) }()
			a := publicationAttempt{pub: p, ctx: t.Context()}
			err := a.stageBlock(rows)
			if limit < encodedSize {
				requireExhaustion(t, err, StagingBytes, limit, 0, encodedSize)
				if len(a.files) != 0 || budget.Usage().Peak[StagingBytes] != 0 {
					t.Fatal("staging refusal created an output or used budget")
				}
				return
			}
			requirePublicationOK(t, err)
			if len(a.files) != 1 || uint64(a.files[0].Size) != limit || budget.Usage().Peak[StagingBytes] != limit {
				t.Fatal("staging did not use the exact encoded size")
			}
		})
	}
}
