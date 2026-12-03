package checkpoint

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
	"github.com/klauspost/compress/zstd"
)

func TestTypedBitsAtWordAndLaneBoundaries(t *testing.T) {
	const value uint64 = 0xfedcba9876543210
	for width := 0; width <= 64; width++ {
		for shift := 0; shift < 8; shift++ {
			end := (shift + width + 7) / 8
			for _, suffix := range []int{0, 8} {
				lane := make([]byte, end+suffix)
				want := make([]byte, len(lane))
				for bit := range shift {
					want[bit/8] |= 1 << (bit % 8)
				}
				copy(lane, want)
				for bit := range width {
					at := shift + bit
					want[at/8] |= byte(value>>bit&1) << (at % 8)
				}
				writeTypedBits(lane, width, shift, value)
				if !bytes.Equal(lane, want) {
					t.Fatalf("width=%d shift=%d suffix=%d: wrote %x, want %x", width, shift, suffix, lane, want)
				}
				reader := typedBits{end: uint16(len(lane)), used: uint8(shift)}
				got, ok := reader.take(want, width)
				if !ok || got != value&(uint64(1)<<width-1) ||
					int(reader.at)*8+int(reader.used) != shift+width {
					t.Fatalf("width=%d shift=%d suffix=%d: read %x, ok=%t, state=%+v", width, shift, suffix, got, ok, reader)
				}
				if end > 0 && width > 0 {
					truncated := typedBits{end: uint16(end - 1), used: uint8(shift)}
					if _, ok := truncated.take(want, width); ok {
						t.Fatalf("width=%d shift=%d: read exceeded lane", width, shift)
					}
				}
			}
		}
	}
}

func TestPackedDecimalDigits(t *testing.T) {
	check := func(value uint64) {
		t.Helper()
		want := len(strconv.FormatUint(value, 10))
		if got := decimalDigits(value); got != want {
			t.Fatalf("decimalDigits(%d) = %d, want %d", value, got, want)
		}
	}
	check(0)
	check(^uint64(0))
	for power := uint64(1); ; power *= 10 {
		check(power - 1)
		check(power)
		check(power + 1)
		if power > ^uint64(0)/10 {
			break
		}
	}
	for bit := range 64 {
		power := uint64(1) << bit
		check(power - 1)
		check(power)
		check(power + 1)
	}
}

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
	return encodePackedTestVersion(t, rows, groupedBlockVersion)
}

func encodePackedTestVersion(t *testing.T, rows []BlockRow, version uint32) []byte {
	t.Helper()
	n, lo, hi, err := blockBounds(rows)
	if err != nil {
		t.Fatal(err)
	}
	var enc packedEncoder
	p, err := enc.encodeVersion(t.Context(), rows, n, lo, hi, version)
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
	cold := r.WithoutDictionary()
	for i := 0; i < len(rows); i += 97 {
		j := len(rows) - 1 - i
		a := r.Cursor(in, positions[i])
		b := cold.Cursor(in, positions[j])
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
			sealBlock(b, r.version, r.Info.Rows, r.Info.MinTime, r.Info.MaxTime)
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
	data, err := enc.encodeVersion(t.Context(), rows, n, lo, hi, groupedBlockVersion)
	if err != nil || data != nil {
		t.Fatalf("expected raw fallback, got %d packed bytes and %v", len(data), err)
	}
}

func TestTypedPackedFields(t *testing.T) {
	rows := make([]BlockRow, 2200)
	for i := range rows {
		a := uint32(0xb8ea00ff) + uint32(i)
		line := fmt.Sprintf("λ\x00 ip=%d.%d.%d.%d id=0x%08X%08x n=%010d n2=%d padded-ip=001.2.003.4 overflow=18446744073709551616\r\n",
			byte(a>>24), byte(a>>16), byte(a>>8), byte(a), a, ^a, i, a)
		rows[i] = BlockRow{Row: store.Row{TS: minBlockTime.Add(time.Duration(i/3) * time.Millisecond), Line: line}, Ordinal: uint64(i)}
	}
	rows[17].Row.Line = "literal \x00 \n\r \u00ff"
	data := encodePackedTest(t, rows)
	r, err := OpenBlock(data)
	requirePublicationOK(t, err)
	cursor := r.Cursor(bytes.NewReader(data), r.Start())
	var scratch BlockScratch
	if _, ok := cursor.PackedFields(); ok {
		t.Fatal("view before advancing")
	}
	for i, want := range rows {
		record, err := cursor.Next(&scratch)
		requirePublicationOK(t, err)
		view, ok := cursor.PackedFields()
		if i == 17 {
			if ok {
				t.Fatal("literal row exposed a view")
			}
			continue
		}
		if !ok || view.SlotCount() != 10 {
			t.Fatalf("row %d slot count %d, available %v", i, view.SlotCount(), ok)
		}
		ip, _ := view.Slot(0)
		firstHex, _ := view.Slot(1)
		decimal, _ := view.Slot(3)
		if ip.Kind != PackedIPv4 || firstHex.Kind != PackedHex || firstHex.Value != ip.Value ||
			firstHex.Uppercase == 0 || firstHex.Width != 8 || decimal.Kind != PackedDecimal || decimal.Width != 10 {
			t.Fatalf("unexpected typed values: ip=%+v hex=%+v decimal=%+v", ip, firstHex, decimal)
		}
		if x, ok := view.Literal(2); !ok || x != "" {
			t.Fatalf("adjacent field boundary = %q, %v", x, ok)
		}
		line := make([]byte, 0, record.LineBytes)
		for j := 0; j <= view.SlotCount(); j++ {
			part, ok := view.Literal(j)
			if !ok {
				t.Fatalf("missing literal %d", j)
			}
			line = append(line, part...)
			if field, ok := view.Slot(j); ok {
				line = field.AppendText(line)
			}
		}
		if string(line) != want.Row.Line {
			t.Fatalf("view reconstructed row %d as %q, want %q", i, line, want.Row.Line)
		}
	}
	if _, err := cursor.Next(&scratch); !errors.Is(err, io.EOF) {
		t.Fatalf("end = %v", err)
	}
	if _, ok := cursor.PackedFields(); ok {
		t.Fatal("end of block exposed a view")
	}
}

func TestTypedColumnChecks(t *testing.T) {
	for _, tc := range []struct {
		name string
		code byte
		lane []byte
		open bool
		next bool
		done bool
	}{
		{"earlier-column reference required", 0, []byte{2, 0, 0}, false, false, false},
		{"invalid predictor", 0, []byte{130, 0, 0}, false, false, false},
		{"invalid width", 0, []byte{0, 65, 0}, false, false, false},
		{"decimal with case bits", 0, []byte{0, 128, 0, 0, 1}, false, false, false},
		{"uppercase digit", 64, []byte{0, 128, 1, 0, 1}, true, false, false},
		{"uppercase letter", 64, []byte{0, 128, 10, 0, 1}, true, true, true},
		{"trailing data", 0, []byte{0, 0, 0, 0}, true, true, false},
		{"nonzero bit padding", 0, []byte{0, 1, 0, 0x81}, true, true, false},
		{"short data", 0, []byte{0, 1, 0}, true, false, false},
		{"invalid decimal padding", 2, []byte{0, 0, 10}, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lane typedReadLane
			if got := lane.open(tc.lane, 0, 0, tc.code, false); got != tc.open {
				t.Fatalf("open = %v, want %v", got, tc.open)
			}
			if !tc.open {
				return
			}
			_, _, ok := lane.next(tc.lane, tc.code, nil)
			if ok != tc.next {
				t.Fatalf("advance = %v, want %v", ok, tc.next)
			}
			if ok && (lane.bits.done(tc.lane) && lane.cases.done(tc.lane)) != tc.done {
				t.Fatalf("column exhaustion = %v, want %v", !tc.done, tc.done)
			}
		})
	}
}

func TestPackedSplitPredictors(t *testing.T) {
	for _, tc := range []struct {
		name string
		pair func(uint64, uint64) (uint64, uint64)
		wide uint32
		mode byte
	}{
		{"narrow source", func(hi, _ uint64) (uint64, uint64) { return hi, hi }, 0, typedXOR},
		{"high word", func(hi, lo uint64) (uint64, uint64) { return hi<<32 | lo, hi }, 1, typedXORHigh},
		{"low word", func(hi, lo uint64) (uint64, uint64) { return hi<<32 | lo, lo }, 1, typedXORLow},
		{"wide target", func(hi, lo uint64) (uint64, uint64) { return hi, lo<<32 | hi }, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const count = 32
			var rows [count]BlockRow
			var pairs [count][2]uint64
			for i := range rows {
				hi := uint64(uint32(i) * 0x9e3779b9)
				lo := uint64(uint32(i) * 0xd31a24a7)
				first, second := tc.pair(hi, lo)
				pairs[i] = [2]uint64{first, second}
				rows[i] = BlockRow{
					Row:     store.Row{TS: minBlockTime, Line: fmt.Sprintf("from=%d to=%d", first, second)},
					Ordinal: uint64(i),
				}
			}
			for _, grouped := range []bool{false, true} {
				var w typedRestartWriter
				var plan typedBlockPlan
				table, err := selectTypedTemplates(t.Context(), rows[:], grouped, false, &plan)
				requirePublicationOK(t, err)
				if _, n := w.encode(rows[:], 0, &plan, table, nil, packedRestartBytes, false); n != count {
					t.Fatalf("encoded %d rows, want %d", n, count)
				}
				g := w.groups[table.groups[1]]
				if g.wideSlots != tc.wide {
					t.Fatalf("wide slots = %b, want %b", g.wideSlots, tc.wide)
				}
				data := w.encodeLane(g, 1, 0, grouped)
				if tc.wide != 2 && data[0] != tc.mode {
					t.Fatalf("grouped=%v mode=%d, want %d", grouped, data[0], tc.mode)
				}
				if tc.wide == 2 && data[0] >= typedXORHigh && data[0] < typedModeEnd {
					t.Fatalf("split predictor selected for a wide target: %d", data[0])
				}
				var lane typedReadLane
				if !lane.open(data, 0, 1, 0, grouped) {
					t.Fatalf("could not open grouped=%v lane", grouped)
				}
				for i, pair := range pairs {
					fields := [1]PackedField{{Value: pair[0]}}
					want := pair[1]
					field, _, ok := lane.next(data, 0, fields[:])
					if !ok || field.Value != want {
						t.Fatalf("row %d = %d, %v, want %d", i, field.Value, ok, want)
					}
				}
				if !lane.bits.done(data) {
					t.Fatal("encoded lane has unconsumed values")
				}
			}
		})
	}
}

func TestMixedBlockVersionsValidateGeneration(t *testing.T) {
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var m Manifest
	files := make(map[string][]byte)
	var expected []BlockRow
	for version := uint32(1); version <= archiveBlockVersion; version++ {
		const count = 48
		prefix := strings.Repeat("café ", 10)
		rows := make([]BlockRow, count)
		for i := range rows {
			rows[i] = BlockRow{Row: store.Row{TS: stamp, Line: fmt.Sprintf("%s%04d", prefix, i+1)}, Ordinal: m.NextOrdinal + uint64(i)}
		}
		raw, err := EncodeBlock(rows)
		requirePublicationOK(t, err)
		b := raw
		var decoded int64
		switch version {
		case dictionaryBlockVersion:
			var enc dictionaryEncoder
			n, err := enc.measure(t.Context(), rows, len(raw))
			requirePublicationOK(t, err)
			b = make([]byte, n)
			requirePublicationOK(t, enc.write(t.Context(), rows, len(raw), stamp, stamp, b))
		case packedBlockVersion:
			b = legacyPackedFixture(t, rows, prefix, len(raw))
		case typedBlockVersion, groupedBlockVersion, archiveBlockVersion:
			b = encodePackedTestVersion(t, rows, version)
		}
		if version != rawBlockVersion {
			decoded = int64(len(raw))
		}
		if v := binary.LittleEndian.Uint32(b); v != version {
			t.Fatalf("version = %d, want %d", v, version)
		}
		block, err := OpenBlock(b)
		requirePublicationOK(t, err)
		cursor := block.Cursor(bytes.NewReader(b), block.Start())
		var scratch BlockScratch
		_, err = cursor.Next(&scratch)
		requirePublicationOK(t, err)
		if _, ok := cursor.PackedFields(); ok != (version >= typedBlockVersion) {
			t.Fatalf("version %d field availability = %v", version, ok)
		}
		name := fmt.Sprintf("bog-segment-%032x", version)
		files[name] = b
		m.Segments = append(m.Segments, Segment{Name: name, Size: int64(len(b)), DecodedSize: decoded, SHA256: digest(b)})
		m.NextOrdinal += count
		expected = append(expected, rows...)
	}
	open := func(name string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(files[name])), nil
	}
	var got []BlockRow
	err := validateManifestBlocks(t.Context(), m, open, func(rows []BlockRow) { got = append(got, rows...) })
	requirePublicationOK(t, err)
	if !slices.Equal(got, expected) {
		t.Fatalf("mixed generation returned %d rows, want exact %d rows", len(got), len(expected))
	}
	name := m.Segments[len(m.Segments)-1].Name
	files[name][len(files[name])-1] ^= 1
	if err := validateManifestBlocks(t.Context(), m, open, nil); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("mixed generation accepted damaged segment: %v", err)
	}
}

func legacyPackedFixture(t *testing.T, rows []BlockRow, prefix string, rawSize int) []byte {
	t.Helper()
	stamp := rows[0].Row.TS
	shape := append([]byte(prefix), packedMarker, 9)
	plain := appendPackedBytes([]byte{0}, shape)
	z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(packedWindowBytes))
	requirePublicationOK(t, err)
	dict := z.EncodeAll(plain, nil)
	requirePublicationOK(t, z.Close())
	var meta, column []byte
	for i, row := range rows {
		if i == 0 {
			meta = binary.AppendVarint(meta, stamp.Unix())
			meta = binary.AppendVarint(meta, int64(stamp.Nanosecond()))
			meta = binary.AppendVarint(meta, int64(row.Ordinal))
		} else {
			meta = append(meta, 0, 0, 2)
		}
		meta = append(meta, 1)
		column = append(column, 2)
	}
	restart := appendPackedBytes(nil, meta)
	restart = append(restart, 1, 1)
	restart = appendPackedBytes(restart, column)
	b := make([]byte, blockHeaderSize)
	b = binary.LittleEndian.AppendUint32(b, uint32(rawSize))
	b = binary.LittleEndian.AppendUint16(b, uint16(len(dict)))
	b = binary.LittleEndian.AppendUint16(b, uint16(len(plain)))
	b = append(b, dict...)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(restart)))
	b = binary.LittleEndian.AppendUint16(b, uint16(len(restart)))
	b = binary.LittleEndian.AppendUint16(b, uint16(len(rows)))
	b = append(b, restart...)
	sealBlock(b, packedBlockVersion, len(rows), stamp, stamp)
	return b
}

func TestGroupedPackedTemplatesPreserveExactFields(t *testing.T) {
	const count = 1800
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	rows := make([]BlockRow, count)
	for i := range rows {
		// The low IP octet and hex word repeat while both the literal and
		// case mask change. The copied low decimal bits predict the hex.
		value := uint32(i/4) * 0x9e3779b9
		entry := fmt.Sprintf("%s id=%03d hex=0x%08x ip=10.%d.%d.6",
			[]string{"Started", "Missing"}[i%2], value&255, value, value>>8&15, value>>16&31)
		if i%3 == 0 {
			entry = fmt.Sprintf("%s id=%03d hex=0x%08X ip=10.%d.%d.6",
				[]string{"Started", "Missing"}[i%2], value&255, value, value>>8&15, value>>16&31)
		}
		rows[i] = BlockRow{Row: store.Row{TS: stamp.Add(time.Duration(i/3) * time.Millisecond), Line: entry}, Ordinal: uint64(i)}
	}
	data := encodePackedTest(t, rows)
	block, err := OpenBlock(data)
	requirePublicationOK(t, err)
	var aliases int
	for id, template := range block.templates {
		if int(template.group) != id {
			aliases++
		}
	}
	if aliases == 0 {
		t.Fatal("fixture did not produce template aliases")
	}
	source := bytes.NewReader(data)
	cursor := block.Cursor(source, block.Start())
	var scratch BlockScratch
	for i, want := range rows {
		at := cursor.Position()
		record, err := cursor.Next(&scratch)
		requirePublicationOK(t, err)
		if record.Time != want.Row.TS || record.Ordinal != want.Ordinal {
			t.Fatalf("wrong key at row %d: %+v", i, record)
		}
		fields, ok := cursor.PackedFields()
		if !ok {
			t.Fatalf("missing fields at row %d", i)
		}
		var reconstructed []byte
		for j := 0; j <= fields.SlotCount(); j++ {
			text, _ := fields.Literal(j)
			reconstructed = append(reconstructed, text...)
			if field, ok := fields.Slot(j); ok {
				reconstructed = field.AppendText(reconstructed)
			}
		}
		if string(reconstructed) != want.Row.Line || len(reconstructed) != record.LineBytes {
			t.Fatalf("row %d reconstructed %q, want %q", i, reconstructed, want.Row.Line)
		}
		if i%113 == 0 {
			seek := block.Cursor(source, at)
			got, err := seek.Next(&scratch)
			requirePublicationOK(t, err)
			line := make([]byte, got.LineBytes)
			requirePublicationOK(t, seek.ReadLine(line))
			if got != record || string(line) != want.Row.Line {
				t.Fatalf("seek %d returned %+v and %q", i, got, line)
			}
		}
	}
}

func TestGroupedPackedPredictorValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
		slot int
	}{
		{"missing earlier slot", []byte{typedSparse + 1, 8, 0, 1, 0}, 0},
		{"unknown predictor", []byte{255, 8, 0, 1, 0}, 1},
		{"nonzero absolute width", []byte{typedSparse, 8, 0, 1, 0}, 0},
		{"overlapping masks", []byte{typedSparse, 0, 1, 1, 0}, 0},
		{"predictor mask outside width", []byte{typedSparse + 1, 2, 0, 4, 0}, 1},
		{"missing repeat bitmap", []byte{typedRepeat, 0, 0, 1, 0}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lane typedReadLane
			if lane.open(tc.data, 0, tc.slot, 0, true) {
				t.Fatal("invalid sparse lane opened")
			}
		})
	}

	data := []byte{typedRepeat, 0, 16, 5, 1, 0b00000110, 0b00001001}
	var lane typedReadLane
	if lane.open(data, 0, 0, 0, false) || !lane.open(data, 0, 0, 0, true) {
		t.Fatal("repeat lane must be accepted only in the grouped format")
	}
	for i, want := range []uint64{17, 17, 17, 20} {
		v, _, ok := lane.next(data, 0, nil)
		if !ok || v.Value != want {
			t.Fatalf("value %d = %+v, %v, want %d", i, v, ok, want)
		}
	}
	if !lane.bits.done(data) || !lane.repeats.done(data) {
		t.Fatal("valid repeated lane was not exhausted")
	}
	data[5] |= 1
	if !lane.open(data, 0, 0, 0, true) {
		t.Fatal("bitmap has a valid header")
	}
	if _, _, ok := lane.next(data, 0, nil); ok {
		t.Fatal("first value cannot repeat")
	}
}
