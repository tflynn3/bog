package history

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	const ipKey = ingest.SourceIPKeyBit | 1234
	posts := []ingest.Posting{{Check: 203<<3 | 1}, {Check: 2 << 3}, {Check: 203<<3 | 3}, {Check: 124 << 3},
		{Key: ipKey, Check: 7<<3 | ingest.SourceIPSelector}, {Key: ipKey + 5, Check: 3<<3 | ingest.SourceIPSelector}}
	want := []densePostingRef{{row: 203, selector: 1}, {row: 2}, {row: 203, selector: 3}, {row: 124},
		{row: 7, selector: ingest.SourceIPSelector, key: ipKey}, {row: 3, selector: ingest.SourceIPSelector, key: ipKey + 5}}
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
	var scratch EventCandidateScratch
	defer scratch.Close()
	requireOK(t, reader.EventCandidateRuns(ctx, epoch, end, work, &scratch, func(next ingest.EventRun) error {
		run = next
		return nil
	}))
	cursor, err := run.Candidates(ctx, filter.IndexKey(), epoch, end, work)
	requireOK(t, err)
	got = got[:0]
	for {
		p, ok, err := cursor.Next()
		requireOK(t, err)
		if !ok {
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

func TestProjectedAddressMissSkipsUnrelatedTypedPages(t *testing.T) {
	var rows []checkpoint.BlockRow
	for i := range denseEventRows + 47 {
		line := fmt.Sprintf("type=USER_CMD cmd=\"id\" addr=192.0.%d.%d res=success", 2*(i/256), i%256)
		rows = append(rows, row(epoch.Add(time.Duration(i)*time.Millisecond), uint64(i), line))
	}
	dir, _ := segmentFixture(t, [][]checkpoint.BlockRow{rows})
	catalog := NewEventCatalog(nil)
	cleanup(t, catalog.Close)
	_, err := catalog.Replace(t.Context(), dir)
	requireOK(t, err)
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)

	filter := ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity},
		SourceIP:    "192.0.1.253", // An absent key between populated address ranges.
	}
	var scratch EventCandidateScratch
	defer scratch.Close()
	start, end := epoch.Add(time.Millisecond), epoch.Add(time.Minute)
	work := store.NewQueryWork(t.Context(), 512)
	err = reader.EventCandidateRuns(t.Context(), start, end, work, &scratch, func(run ingest.EventRun) error {
		cur, err := run.Candidates(t.Context(), filter.IndexKey(), start, end, work)
		if err != nil {
			return err
		}
		if _, ok, err := cur.Next(); ok || err != nil {
			t.Fatalf("address miss yielded %t, %v", ok, err)
		}
		return nil
	})
	requireOK(t, err)
	if scratch.postIndex == nil || scratch.locatorIndex != nil || scratch.raw.source.seg != nil {
		t.Fatal("an unrelated address must be rejected by the posting references alone")
	}
}

func TestEventCandidateScratchReuseAcrossSegments(t *testing.T) {
	const count = 2*projectedPageRows + 47
	address := func(i int) string { return fmt.Sprintf("10.0.%d.%d", i/256, i%256) }
	blocks := make([][]checkpoint.BlockRow, 2)
	for segment := range blocks {
		for i := range count {
			ordinal := segment*count + i
			line := fmt.Sprintf(`type=USER_CMD cmd="stat /srv/%d" addr=%s res=success`, ordinal, address(i))
			blocks[segment] = append(blocks[segment], row(epoch.Add(time.Duration(ordinal)*time.Millisecond), uint64(ordinal), line))
		}
	}
	dir, _ := segmentFixture(t, blocks)
	catalog := NewEventCatalog(nil)
	cleanup(t, catalog.Close)
	_, err := catalog.Replace(t.Context(), dir)
	requireOK(t, err)
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)
	for worker := range 4 {
		t.Run(fmt.Sprint(worker), func(t *testing.T) {
			t.Parallel()
			for _, index := range []int{count - 5 - worker, 17 + worker, projectedPageRows + 71 + worker, count - 5 - worker} {
				func() {
					scratch := AcquireEventCandidateScratch()
					defer scratch.Release()
					ctx := t.Context()
					work := store.NewQueryWork(ctx, 1<<20)
					filter := ingest.OCSFFilter{
						EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity},
						SourceIP:    address(index),
					}
					end := epoch.Add(time.Minute)
					var segment int
					err := reader.EventCandidateRuns(ctx, epoch, end, work, scratch, func(run ingest.EventRun) error {
						cursor, err := run.Candidates(ctx, filter.IndexKey(), epoch, end, work)
						requireOK(t, err)
						p, ok, err := cursor.Next()
						requireOK(t, err)
						want := blocks[segment][index]
						if !ok || p.Ordinal != want.Ordinal {
							t.Fatalf("posting = %+v, present = %t, want ordinal %d", p, ok, want.Ordinal)
						}
						event, err := run.Project(p, work)
						requireOK(t, err)
						if !filter.Matches(event) || event.CommandLine != fmt.Sprintf("stat /srv/%d", want.Ordinal) {
							t.Fatalf("projection = %+v for ordinal %d", event, want.Ordinal)
						}
						raw, err := run.Load(p, work)
						requireOK(t, err)
						if raw != want.Row {
							t.Fatalf("raw row = %+v, want %+v", raw, want.Row)
						}
						segment++
						return nil
					})
					requireOK(t, err)
					if segment != len(blocks) {
						t.Fatalf("visited %d segments, want %d", segment, len(blocks))
					}
				}()
			}
		})
	}
}

func TestWarmExactProjectionRechecksSidecar(t *testing.T) {
	const count = projectedPageRows + 17
	const target = count - 1
	var rows []checkpoint.BlockRow
	for i := range count {
		line := fmt.Sprintf(`type=USER_CMD cmd="stat /srv/%d" addr=10.0.%d.%d res=success`, i, i/256, i%256)
		rows = append(rows, row(epoch.Add(time.Duration(i)*time.Millisecond), uint64(i), line))
	}
	dir, manifest := segmentFixture(t, [][]checkpoint.BlockRow{rows})
	catalog := NewEventCatalog(nil)
	cleanup(t, catalog.Close)
	ctx := t.Context()
	_, err := catalog.Replace(ctx, dir)
	requireOK(t, err)
	reader, err := catalog.AcquireCurrent()
	requireOK(t, err)
	cleanup(t, reader.Close)
	filter := ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity},
		SourceIP:    fmt.Sprintf("10.0.%d.%d", target/256, target%256),
		CommandLine: fmt.Sprintf("stat /srv/%d", target),
	}
	end := epoch.Add(time.Minute)
	for _, warm := range []bool{false, true} {
		var scratch EventCandidateScratch
		defer scratch.Close()
		work := store.NewQueryWork(ctx, 1<<20)
		err := reader.EventCandidateRuns(ctx, epoch, end, work, &scratch, func(run ingest.EventRun) error {
			cursor, err := run.Candidates(ctx, filter.IndexKey(), epoch, end, work)
			requireOK(t, err)
			post, ok, err := cursor.Next()
			requireOK(t, err)
			if !ok || post.Ordinal != target {
				t.Fatalf("got posting %+v, present %t", post, ok)
			}
			event, err := run.Project(post, work)
			requireOK(t, err)
			if !filter.Matches(event) {
				t.Fatalf("got projection %+v", event)
			}
			if !warm {
				return nil
			}
			if scratch.locatorIndex != nil {
				t.Fatal("warm lookup decoded the locator page")
			}
			if _, err := run.Project(post, store.NewQueryWork(ctx, 1)); !errors.Is(err, store.ErrQueryWorkExhausted) {
				t.Fatalf("cached projection with insufficient work returned %v", err)
			}
			path := filepath.Join(dir, manifest.Segments[0].Name+eventIndexSuffix)
			data, err := os.ReadFile(path)
			requireOK(t, err)
			requireOK(t, os.Rename(path, path+".old"))
			requireOK(t, os.WriteFile(path, data, 0600))
			if _, err := run.Project(post, work); !errors.Is(err, ErrIntegrity) {
				t.Fatalf("cached projection with replaced sidecar returned %v", err)
			}
			return nil
		})
		requireOK(t, err)
	}
}
