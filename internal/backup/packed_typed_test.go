package backup

import "testing"

func TestOfflineTypedColumn(t *testing.T) {
	for _, tc := range []struct {
		name  string
		code  byte
		lane  []byte
		prior []uint64
		want  []string
		valid bool
	}{
		{"unaligned values", 0, []byte{0, 5, 0, 0x3f, 0x02}, nil, []string{"31", "17"}, true},
		{"decreasing previous values", 0, []byte{1, 0, 1, 5}, nil, []string{"5", "4", "3"}, true},
		{"high word", 32, []byte{66, 0, 0}, []uint64{0x01020304abcdef00}, []string{"1.2.3.4"}, true},
		{"low word", 71, []byte{98, 128, 0, 0, 0b00000101}, []uint64{0xfedcba9800abcdef}, []string{"00abcDeF"}, true},
		{"nonzero bit padding", 0, []byte{0, 1, 0, 0x81}, nil, []string{"1"}, false},
		{"trailing byte", 0, []byte{0, 0, 0, 0}, nil, []string{"0"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, ok := unpackColumn(tc.lane, len(tc.prior), tc.code)
			if !ok {
				t.Fatal("unexpected invalid column header")
			}
			for _, want := range tc.want {
				buf, _, ok := col.appendValue(nil, tc.code, tc.prior)
				if !ok || string(buf) != want {
					t.Fatalf("decoded %q, %v, want %q", buf, ok, want)
				}
			}
			if got := !col.needsRow && col.data.exhausted() && col.cases.exhausted(); got != tc.valid {
				t.Fatalf("column exhaustion = %v, want %v", got, tc.valid)
			}
		})
	}
}

func TestOfflineGroupedPackedColumns(t *testing.T) {
	// The first value borrows bits from the previous slot. The second
	// repeats the value even though the previous slot has changed.
	data := []byte{164, 8, 0, 0x80, 1, 1, 0b10, 0b01}
	if _, ok := unpackColumn(data, 1, 0); ok {
		t.Fatal("v4 reader accepted v5 predictor")
	}
	col, ok := unpackColumnVersion(data, 1, 0, true)
	if !ok {
		t.Fatal("v5 reader rejected grouped predictor")
	}
	for _, prior := range []uint64{7, 42} {
		line, value, ok := col.appendValue(nil, 0, []uint64{prior})
		if !ok || value != 135 || string(line) != "135" {
			t.Fatalf("reconstructed %q, %d, valid=%v, want 135", line, value, ok)
		}
	}
	if !col.data.exhausted() || !col.repeats.exhausted() {
		t.Fatal("grouped lane not exhausted")
	}
	data[6] |= 1
	col, ok = unpackColumnVersion(data, 1, 0, true)
	if !ok {
		t.Fatal("bitmap has a valid header")
	}
	if _, _, ok := col.appendValue(nil, 0, []uint64{7}); ok {
		t.Fatal("first value cannot repeat")
	}
}
