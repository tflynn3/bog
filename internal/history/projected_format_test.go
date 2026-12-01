package history

import (
	"bytes"
	"testing"
)

func TestProjectedIPv4Encoding(t *testing.T) {
	for _, tc := range []struct {
		text string
		ip   []byte
	}{
		{"0.0.0.0", []byte{1, 0, 0, 0, 0}},
		{"255.192.0.2", []byte{1, 255, 192, 0, 2}},
		{"", nil},
		{"2001:db8::8", nil},
		{"::ffff:192.0.2.8", nil},
		{"001.2.3.4", nil},
	} {
		t.Run(tc.text, func(t *testing.T) {
			legacy := appendProjectedText(nil, tc.text, nil)
			encoded := appendProjectedIP(nil, tc.text, nil)
			want := tc.ip
			if want == nil {
				want = legacy
			}
			if !bytes.Equal(encoded, want) {
				t.Fatalf("encoded %x, want %x", encoded, want)
			}
			for _, data := range [][]byte{legacy, encoded} {
				in := projectInput{data: append(bytes.Clone(data), 0)}
				if got := in.ip(); got != tc.text || in.bad || in.textBytes != len(tc.text) || !bytes.Equal(in.data, []byte{0}) {
					t.Fatalf("decoded %q at byte state %+v", got, in)
				}
				in = projectInput{data: data, skipText: true}
				if got := in.ip(); (got == "") != (tc.text == "") || in.bad || in.textBytes != len(tc.text) {
					t.Fatalf("validation decoded %q at byte state %+v", got, in)
				}
			}
		})
	}
	malformed := projectInput{data: []byte{1, 192, 0, 2}}
	if got := malformed.ip(); got != "" || !malformed.bad {
		t.Fatalf("truncated address decoded as %q", got)
	}
}
