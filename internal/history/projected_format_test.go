package history

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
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

func TestProjectionColumnsRoundTrip(t *testing.T) {
	events := []ingest.OCSFEvent{
		{Event: ingest.Event{ClassUID: ingest.ProcessActivity, Status: 1}, ActivityID: 1, CommandLine: "true"},
		{Event: ingest.Event{ClassUID: ingest.AccountChange, User: "café"}, ActivityID: 6, ActorUID: "1000", UserUID: "1001"},
		{Event: ingest.Event{ClassUID: ingest.Authentication, Status: 1, User: "test", SourceIP: "2001:db8::2"}},
		{Event: ingest.Event{ClassUID: ingest.HTTPActivity, Code: 204, Method: "GET", Path: "/π", SourceIP: "10.0.0.19"}},
		{Event: ingest.Event{ClassUID: ingest.HTTPActivity, Code: 599, Method: "POST", Path: "/path", SourceIP: "10.15.31.251"}},
	}
	var source []byte
	var state projectionState
	block := checkpoint.BlockReader{}
	for i, event := range events {
		pos := block.PositionAt(100+uint32(i/2), uint32((i%2)*900+1))
		source = state.append(source, projectedRow{Position{epoch.Add(time.Duration(i/3) * time.Millisecond), uint64(i)}, event, pos}, nil)
	}
	var c projectionColumns
	packed := c.encode(nil, source, len(events))
	for _, tc := range []struct {
		name  string
		bytes []byte
		count int
		valid bool
	}{
		{"exact", packed, len(events), true},
		{"truncation", packed[:len(packed)-1], len(events), false},
		{"trailing data", append(bytes.Clone(packed), 0), len(events), false},
		{"missing row", packed, len(events) + 1, false},
		{"extra row", packed, len(events) - 1, false},
		{"oversized lane", binary.AppendUvarint(nil, 1<<40), len(events), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := decodeProjectionColumns(nil, tc.bytes, tc.count)
			if tc.valid && !bytes.Equal(got, source) || !tc.valid && got != nil {
				t.Fatalf("decoded %x, valid = %v", got, tc.valid)
			}
		})
	}
}

func TestDensePostingReferences(t *testing.T) {
	posts := []ingest.Posting{{Check: 203<<2 | 1}, {Check: 2 << 2}, {Check: 203<<2 | 3}, {Check: 124 << 2}}
	want := []densePostingRef{{203, 1}, {2, 0}, {203, 3}, {124, 0}}
	encoded := encodeDensePostings(nil, posts)
	refs := make([]densePostingRef, len(want))
	if !decodeDensePostings(&projectInput{data: encoded}, refs, 204) || !slices.Equal(refs, want) {
		t.Fatalf("decoded refs %v, want %v", refs, want)
	}
	for _, data := range [][]byte{encoded[:len(encoded)-1], append(bytes.Clone(encoded), 0), binary.AppendVarint(nil, 1<<40)} {
		if decodeDensePostings(&projectInput{data: data}, refs, 204) {
			t.Fatalf("accepted malformed references %x", data)
		}
	}
}

func TestDenseProjectionScansAndPostings(t *testing.T) {
	const count = denseEventRows + 47
	var rows []checkpoint.BlockRow
	var want []uint64
	for i := range count {
		path, status := fmt.Sprintf("/test/%d", i%49), 200
		if i%47 == 0 {
			path, status = "/selected", 404
			want = append(want, uint64(i))
		}
		line := fmt.Sprintf(`192.0.2.%d - - [02/Jan/2026:00:00:01 +0000] "GET %s?k=%d HTTP/1.1" %d 1`, i%256, path, i, status)
		rows = append(rows, row(epoch.Add(time.Duration(i/3)*time.Millisecond), uint64(i), line))
	}
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{rows})
	catalog := NewEventCatalog(nil)
	cleanup(t, catalog.Close)
	ctx := t.Context()
	_, err := catalog.Replace(ctx, dir)
	requireOK(t, err)
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)
	index := reader.gen.segments[0].events.projection
	if !index.dense || !index.pages[0].columnar || len(index.postPage) < 2 {
		t.Fatalf("fixture did not cross dense posting and projection pages")
	}

	end := epoch.Add(time.Second)
	filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.HTTPActivity, Path: "/selected", Code: 404}}
	work := store.NewQueryWork(ctx, 1<<27)
	var got []uint64
	requireOK(t, reader.ScanProjectedEvents(ctx, epoch, end, filter, work, func(event ProjectedEvent) error {
		got = append(got, event.Ordinal)
		if raw, err := reader.ReadProjectedLine(ctx, event.Position, work); err != nil || raw != rows[event.Ordinal].Row {
			t.Fatalf("projection raw row = %+v, %v", raw, err)
		}
		return nil
	}))
	if !slices.Equal(got, want) {
		t.Fatalf("projected matches %v, want %v", got, want)
	}

	// Read the run after the visit callback returns, as the command's
	// ordered merge does.
	var run ingest.EventRun
	requireOK(t, reader.EventRuns(ctx, epoch, end, work, func(next ingest.EventRun) error {
		run = next
		return nil
	}))
	at, err := run.Seek(filter.IndexKey(), epoch, work)
	requireOK(t, err)
	got = got[:0]
	for ; at < run.Count; at++ {
		p, err := run.Read(at, work)
		requireOK(t, err)
		if p.Key != filter.IndexKey() {
			break
		}
		raw, err := run.Load(p, work)
		requireOK(t, err)
		if raw != rows[p.Ordinal].Row {
			t.Fatalf("posting raw row = %+v", raw)
		}
		got = append(got, p.Ordinal)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("posting matches %v, want %v", got, want)
	}
}
