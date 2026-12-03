package history

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func TestProjectedKeyRangeDeltas(t *testing.T) {
	want := []projectedKeyRange{{key: 0, first: 3, count: 100}, {key: 1<<63 - 1, first: 110, count: 1}}
	var data []byte
	var prev projectedKeyRange
	for _, r := range want {
		data = appendKeyRange(data, r, prev)
		prev = r
	}
	in := projectInput{data: data}
	prev = projectedKeyRange{}
	for _, r := range want {
		got, ok := readKeyRange(&in, prev, 111)
		if !ok || got != r {
			t.Fatalf("decoded %+v, %v, want %+v", got, ok, r)
		}
		prev = got
	}
	if len(in.data) != 0 {
		t.Fatalf("leftover range bytes: %x", in.data)
	}

	for _, tc := range []struct {
		name string
		data []byte
		prev projectedKeyRange
	}{
		{"truncated", []byte{1, 1}, projectedKeyRange{}},
		{"zero count", []byte{1, 1, 0}, projectedKeyRange{}},
		{"first beyond postings", []byte{1, 112, 1}, projectedKeyRange{}},
		{"end beyond postings", []byte{1, 110, 2}, projectedKeyRange{}},
		{"key overflow", []byte{1, 0, 1}, projectedKeyRange{key: ^uint64(0)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := readKeyRange(&projectInput{data: tc.data}, tc.prev, 111); ok {
				t.Fatalf("accepted malformed range %+v", got)
			}
		})
	}
}

func TestProjectedExactFieldRuns(t *testing.T) {
	for _, tc := range []struct {
		name    string
		command string
		count   int
		dense   bool
	}{
		{"legacy", "id", 8, false},
		{"explicit", "id", projectedPageRows + 47, false},
		{"external text", strings.Repeat("é", projectedInlineText/2+1), denseEventRows + 47, false},
		{"dense", "id", 2*projectedPageRows + 47, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testProjectedExactFieldRuns(t, tc.command, tc.count, tc.dense)
		})
	}
}

func testProjectedExactFieldRuns(t *testing.T, command string, count int, dense bool) {
	t.Helper()
	stamp := func(i int) time.Time { return epoch.Add(time.Duration(i) * time.Millisecond) }
	var rows []checkpoint.BlockRow
	var wantCommand, wantUser []uint64
	for i := range count {
		var line string
		if i%2 == 0 {
			token := command
			if i%4 != 0 {
				token = fmt.Sprintf("id %d", i)
			} else if i >= count/2 {
				wantCommand = append(wantCommand, uint64(i))
			}
			line = fmt.Sprintf(`type=USER_CMD msg=audit(9.1:%d): auid=42 cmd=%q addr=2001:0DB8::7 res=success`, i, token)
		} else {
			user := fmt.Sprintf("user%d", i)
			if i%5 == 1 {
				user = "Ana"
				if i >= count/2 {
					wantUser = append(wantUser, uint64(i))
				}
			}
			line = fmt.Sprintf("Jan 2 00:00:00 edge sshd[%d]: Accepted publickey for %s from 2001:0DB8::8 port 22 ssh2", i, user)
		}
		rows = append(rows, row(stamp(i), uint64(i), line))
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
	index := reader.gen.segments[0].events.projection
	if index.dense != dense || (count > legacyEventRows) != (len(index.exactPages) != 0) {
		t.Fatalf("fixture produced dense=%t with %d range pages", index.dense, len(index.exactPages))
	}
	for _, tc := range []struct {
		filter ingest.OCSFFilter
		want   []uint64
	}{
		{ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity}, CommandLine: command}, wantCommand},
		{ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "Ana", Status: ingest.Success}}, wantUser},
		{ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.ProcessActivity}, CommandLine: "absent"}, nil},
		{ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana"}}, nil},
	} {
		var scratch EventCandidateScratch
		defer scratch.Close()
		key, ok := tc.filter.ExactFieldKey()
		if !ok {
			t.Fatalf("no exact key for %+v", tc.filter)
		}
		start, end := stamp(count/2), stamp(count)
		work := store.NewQueryWork(ctx, 8<<20)
		var got []uint64
		requireOK(t, reader.ExactFieldEventRuns(ctx, start, end, key, work, &scratch, func(run ingest.EventRun) error {
			cursor, err := run.Candidates(ctx, key, start, end, work)
			requireOK(t, err)
			for {
				p, ok, err := cursor.Next()
				requireOK(t, err)
				if !ok {
					return nil
				}
				raw, err := run.Load(p, work)
				requireOK(t, err)
				var event ingest.OCSFEvent
				if run.Project != nil {
					event, err = run.Project(p, work)
					requireOK(t, err)
				} else {
					event, ok = ingest.ProjectEvent(raw.Line)
					if !ok {
						t.Fatalf("legacy row %d did not project", p.Ordinal)
					}
				}
				if raw != rows[p.Ordinal].Row || !tc.filter.Matches(event) {
					t.Fatalf("posting %d loaded %+v with %+v", p.Ordinal, raw, event)
				}
				got = append(got, p.Ordinal)
			}
		}))
		if !slices.Equal(got, tc.want) {
			t.Fatalf("ordinals %v, want %v", got, tc.want)
		}
		if len(tc.want) == 0 && (scratch.locatorIndex != nil || scratch.raw.source.seg != nil) {
			t.Fatal("miss read an unrelated projection or raw block")
		}
	}
	if len(index.exactPages) == 0 {
		return
	}

	// Remove the verified range section while maintaining the outer digest.
	// A restart must reject the incomplete derived index and reconstruct it.
	name := filepath.Join(dir, manifest.Segments[0].Name+eventIndexSuffix)
	original, err := os.ReadFile(name)
	requireOK(t, err)
	bad := bytes.Clone(original[:index.exactPages[0].offset-projectedPageHeader])
	digest := sha256.Sum256(bad)
	requireOK(t, os.WriteFile(name, append(bad, digest[:]...), 0600))
	requireOK(t, reader.Close())
	requireOK(t, catalog.Close())
	restarted := NewEventCatalog(nil)
	cleanup(t, restarted.Close)
	_, err = restarted.Replace(ctx, dir)
	requireOK(t, err)
	rebuilt, err := os.ReadFile(name)
	requireOK(t, err)
	if !bytes.Equal(original, rebuilt) {
		t.Fatal("rebuilt sidecar did not reproduce its verified ranges")
	}
}
