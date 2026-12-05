package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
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

const remoteTestLogin = "Jan 2 00:00:00 app sshd[1]: Failed password for café-user from 192.0.2.15 port 42 ssh2"
const remoteTestLiteral = "Failed password for"

func remoteTestIndex(t *testing.T, rows []checkpoint.BlockRow, events bool) ([]byte, []byte, checkpoint.BlockReader, *remoteSearchIndex) {
	t.Helper()
	block, err := checkpoint.EncodeBlock(rows)
	requireOK(t, err)
	reader, err := checkpoint.OpenBlock(block)
	requireOK(t, err)
	source := sha256.Sum256(block)
	builder := remoteSearchBuilder{events: events}
	data, err := builder.build(t.Context(), block, source)
	requireOK(t, err)
	index := new(remoteSearchIndex)
	requireOK(t, index.decode(data, source, int64(len(block)), &reader))
	return block, data, reader, index
}

func remoteTestRead(t *testing.T, block []byte, received *int) remoteSearchReadRange {
	t.Helper()
	source := sha256.Sum256(block)
	return func(_ context.Context, digest [sha256.Size]byte, size, at int64, dst []byte) error {
		if digest != source || size != int64(len(block)) || at < 0 || at >= size ||
			at%remoteSearchRangeBytes != 0 || int64(len(dst)) != min(remoteSearchRangeBytes, size-at) {
			return fmt.Errorf("unexpected object range %x %d %d+%d", digest, size, at, len(dst))
		}
		*received += copy(dst, block[at:])
		return nil
	}
}

func TestRemoteSearchSelectivityAndExactResults(t *testing.T) {
	ctx := t.Context()
	rows := make([]checkpoint.BlockRow, 12_000)
	tie := epoch.Add(3_000 * time.Millisecond)
	end := epoch.Add(6 * time.Second)
	for i := range rows {
		// Decimal IDs and offsets fill an ordinary bitmap with numeric windows.
		line := fmt.Sprintf("unrelated worker message: blk_-%020d offset=%020d peer=192.0.2.%d",
			uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+2)*0xbf58476d1ce4e5b9, i%254+1)
		rows[i] = row(epoch.Add(time.Duration(i/2)*time.Millisecond), uint64(i), line)
	}
	rows[6000].Row.Line = remoteTestLogin
	rows[6001].Row.Line = remoteTestLogin
	rows[6002].Row.Line = strings.Replace(remoteTestLogin, "café-user", "Café-user", 1)
	rows[6003].Row.Line = strings.Replace(remoteTestLogin, "192.0.2.15", "192.0.2.16", 1)
	decoy := "different whitespace and no exact raw match"
	for start := 0; start+rawIndexWindow <= len(remoteTestLiteral); start++ {
		decoy += "/" + remoteTestLiteral[start:start+rawIndexWindow]
	}
	rows[6004].Row.Line = decoy
	block, _, _, index := remoteTestIndex(t, rows, true)
	for _, tc := range []struct {
		name string
		q    Query
		max  int
	}{
		{"rare case-sensitive literal", Query{Start: epoch, End: end, Contains: remoteTestLiteral}, len(block) / 10},
		{"resume tied rows", Query{Start: tie, End: tie.Add(time.Nanosecond), Contains: "café-user", After: &Position{tie, 6000}}, len(block) / 10},
		{"short literal uses exact fallback", Query{Start: tie, End: tie.Add(time.Nanosecond), Contains: "é"}, len(block) / 10},
		{"missing literal", Query{Start: epoch, End: end, Contains: "missing marker 171d3c3d"}, 0},
		{"outside archived time", Query{Start: end, End: end.Add(time.Second)}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var want, got []checkpoint.BlockRow
			for _, r := range rows {
				key := Position{r.Row.TS, r.Ordinal}
				if !key.Time.Before(tc.q.Start) && key.Time.Before(tc.q.End) &&
					(tc.q.After == nil || tc.q.After.less(key)) && strings.Contains(r.Row.Line, tc.q.Contains) {
					want = append(want, r)
				}
			}
			var received int
			requireOK(t, index.scanRaw(ctx, remoteTestRead(t, block, &received), tc.q, nil,
				func(r checkpoint.BlockRow) error {
					got = append(got, r)
					return nil
				}))
			if !slices.Equal(got, want) || received > tc.max {
				t.Fatalf("raw got %v, want %v, transferred %d bytes, cap %d", got, want, received, tc.max)
			}
			t.Logf("raw read %d of %d encoded object bytes", received, len(block))
		})
	}
	for _, tc := range []struct {
		name, user, ip string
		status         int
		want           []checkpoint.BlockRow
		max            int
	}{
		{"same exact original for tied projected events", "café-user", "192.0.2.15", 2, rows[6000:6002], len(block) / 10},
		{"case-sensitive field", "Café-user", "192.0.2.15", 2, rows[6002:6003], len(block) / 10},
		{"fields in different rows", "Café-user", "192.0.2.16", 2, nil, len(block) / 10},
		{"status miss", "café-user", "192.0.2.15", 1, nil, 0},
		{"address miss", "café-user", "198.51.100.99", 2, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: tc.user, Status: tc.status}, SourceIP: tc.ip}
			var got []checkpoint.BlockRow
			var received int
			requireOK(t, index.scanEvents(ctx, &remoteSearchReader{ctx: ctx, index: index, read: remoteTestRead(t, block, &received)}, epoch, end, filter, nil, nil,
				func(r checkpoint.BlockRow, e ingest.OCSFEvent) error {
					if !filter.Matches(e) {
						t.Fatalf("filter did not match %+v", e)
					}
					got = append(got, r)
					return nil
				}))
			if !slices.Equal(got, tc.want) || received > tc.max {
				t.Fatalf("events got %v, want %v, transferred %d bytes, cap %d", got, tc.want, received, tc.max)
			}
			t.Logf("OCSF read %d of %d encoded object bytes", received, len(block))
		})
	}
}

func TestRemoteSearchRejectsInvalidIndexAndRange(t *testing.T) {
	rows := []checkpoint.BlockRow{row(epoch, 0, strings.Repeat("a", remoteSearchRangeBytes+10))}
	block, data, reader, _ := remoteTestIndex(t, rows, false)
	source := sha256.Sum256(block)
	groupAt := binary.Size(remoteSearchHeader{}) + 2*sha256.Size
	for _, tc := range []struct {
		name, diagnostic string
		change           func([]byte)
	}{
		{"wrong source", "differs from placement", func(b []byte) { b[len(remoteSearchMagic)] ^= 1 }},
		{"bad row count", "invalid search group", func(b []byte) {
			const timeSize = 8 + 4
			binary.LittleEndian.PutUint32(b[groupAt+2*timeSize+8:], 2)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := bytes.Clone(data)
			tc.change(bad)
			var index remoteSearchIndex
			if err := index.decode(bad, source, int64(len(block)), &reader); !errors.Is(err, ErrIntegrity) ||
				!strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("open modified index = %v", err)
			}
		})
	}
	var index remoteSearchIndex
	requireOK(t, index.decode(data, source, int64(len(block)), &reader))
	var received int
	read := remoteTestRead(t, block, &received)
	altered := func(ctx context.Context, source [sha256.Size]byte, size, at int64, dst []byte) error {
		if err := read(ctx, source, size, at, dst); err != nil {
			return err
		}
		if at != 0 {
			dst[0] ^= 1
		}
		return nil
	}
	visit := func(checkpoint.BlockRow) error { return errors.New("unexpected row") }
	q := Query{Start: epoch, End: epoch.Add(time.Second), Contains: "a"}
	err := index.scanRaw(t.Context(), altered, q, nil, visit)
	if !errors.Is(err, ErrIntegrity) || !strings.Contains(err.Error(), "object range digest mismatch") {
		t.Fatalf("read corrupted second range = %v", err)
	}
	received = 0
	work := store.NewQueryWork(t.Context(), 1)
	if err := index.scanRaw(t.Context(), read, q, work, visit); !errors.Is(err, store.ErrQueryWorkExhausted) || received != 0 {
		t.Fatalf("underfunded query = %v after reading %d bytes", err, received)
	}
}

func TestRemoteSearchProjectionIdentity(t *testing.T) {
	projector, err := ingest.CompileEventMappings([]byte(`{"mappings":[{"class_uid":3002,
		"pattern":"^login user=(?P<user>[^ ]+) ip=(?P<ip>[^ ]+)$",
		"fields":{"user.name":"${user}","src_endpoint.ip":"${ip}","status_id":1}}]}`))
	requireOK(t, err)
	rows := []checkpoint.BlockRow{row(epoch, 0, "login user=local ip=192.0.2.15")}
	for _, events := range []bool{false, true} {
		t.Run(fmt.Sprintf("built-in-index=%t", events), func(t *testing.T) {
			block, _, _, index := remoteTestIndex(t, rows, events)
			ctx := t.Context()
			filter := ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "local", Status: 1}}
			var got []checkpoint.BlockRow
			var received int
			requireOK(t, index.scanEvents(ctx, &remoteSearchReader{ctx: ctx, index: index, read: remoteTestRead(t, block, &received)}, epoch, epoch.Add(time.Second), filter, projector, nil,
				func(r checkpoint.BlockRow, event ingest.OCSFEvent) error {
					if event.SourceIP != "192.0.2.15" {
						t.Fatalf("mapped event = %+v", event)
					}
					got = append(got, r)
					return nil
				}))
			if !slices.Equal(got, rows) || received == 0 {
				t.Fatalf("new mapping returned %v and read %d bytes", got, received)
			}
		})
	}
}

func TestRemoteSearchPlacementCompatibility(t *testing.T) {
	rows := []checkpoint.BlockRow{row(epoch, 0, remoteTestLogin)}
	block, data, reader, _ := remoteTestIndex(t, rows, true)
	name := "bog-segment-00000000000000000000000000000001"
	s := segment{name: name, digest: sha256.Sum256(block), block: reader, archiveRows: 1,
		lo: epoch, hi: epoch, maxLineBytes: len(remoteTestLogin),
		points: []seekPoint{{Position{Time: epoch}, reader.Start()}}}
	remote := &rangeTestStore{data: block, corrupt: -1}
	run := makeArchiveRun(remote, &s, block)
	var builder remoteSearchBuilder
	encoded, err := builder.pack(data)
	requireOK(t, err)
	requireOK(t, builder.encoder.Close())
	run.search = archiveDiskSearch{Bytes: uint32(len(encoded)), PlainBytes: uint32(len(data)), Digest: sha256.Sum256(encoded)}
	p := &archivePlacement{store: remote, runs: map[string]*archiveRun{name: run}, rows: 1}
	path := t.TempDir()
	dir, err := os.Open(path)
	requireOK(t, err)
	t.Cleanup(func() { requireOK(t, dir.Close()) })
	ctx := t.Context()
	requireOK(t, run.search.publish(ctx, dir, name, nil, encoded))
	requireOK(t, writeArchivePlacement(dir, p))
	persisted, err := readArchivePlacement(dir, remote)
	requireOK(t, err)
	s.remote = persisted.runs[name]
	if s.remote.search != run.search || persisted.rows != 1 || len(remote.calls) != 0 {
		t.Fatalf("restored placement = %+v, reads = %v", s.remote.search, remote.calls)
	}
	var scratch remoteSearchWorkspace
	work := store.NewQueryWork(ctx, 1)
	if err := scratch.open(ctx, dir, &s, work); !errors.Is(err, store.ErrQueryWorkExhausted) {
		t.Fatalf("unfunded metadata read = %v", err)
	}
	requireOK(t, scratch.open(ctx, dir, &s, nil))
	if len(remote.calls) != 0 {
		t.Fatalf("opening an index read object ranges %v", remote.calls)
	}
	// An index with a new checksum still has to match the digest selected
	// by placement. Even a query miss must not trust an altered summary.
	tampered := bytes.Clone(encoded)
	tampered[len(tampered)-1] ^= 1
	checksum := sha256.Sum256(tampered)
	requireOK(t, os.WriteFile(filepath.Join(path, run.search.name(name)), append(tampered, checksum[:]...), 0600))
	if err := new(remoteSearchWorkspace).open(ctx, dir, &s, nil); !errors.Is(err, store.ErrArchiveUnavailable) {
		t.Fatalf("open altered metadata = %v", err)
	}

	// The old placement stores the same run and seeks without an index
	// descriptor. It must hydrate a legacy reader with the aligned hashes.
	legacy, err := os.ReadFile(filepath.Join(path, archivePlacementName))
	requireOK(t, err)
	legacy = legacy[:len(legacy)-sha256.Size-binary.Size(archiveDiskSearch{})]
	copy(legacy, archivePlacementV1)
	sum := sha256.Sum256(legacy)
	requireOK(t, os.WriteFile(filepath.Join(path, archivePlacementName), append(legacy, sum[:]...), 0600))
	persisted, err = readArchivePlacement(dir, remote)
	requireOK(t, err)
	old := persisted.runs[name]
	if old.search.Bytes != 0 || !slices.Equal(old.ranges, run.ranges) || !slices.Equal(old.points, run.points) {
		t.Fatalf("legacy placement = %+v", old)
	}
	requireOK(t, pruneRemoteSearchIndexes(dir, persisted))
	if _, err := os.Stat(filepath.Join(path, run.search.name(name))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unselected index remains: %v", err)
	}
}

func TestRemoteSearchHeldRangeCanCancelWithoutBlockingAnotherScan(t *testing.T) {
	rows := []checkpoint.BlockRow{row(epoch, 0, remoteTestLogin)}
	block, _, _, index := remoteTestIndex(t, rows, true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	held := make(chan struct{})
	done := make(chan error, 1)
	wait := func(ctx context.Context, _ [sha256.Size]byte, _, _ int64, _ []byte) error {
		close(held)
		<-ctx.Done()
		return ctx.Err()
	}
	q := Query{Start: epoch, End: epoch.Add(time.Second), Contains: remoteTestLogin}
	go func() {
		done <- index.scanRaw(ctx, wait, q, nil, func(checkpoint.BlockRow) error {
			return errors.New("unexpected row from held range")
		})
	}()
	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal("range read did not start")
	}
	var received int
	var got []checkpoint.BlockRow
	requireOK(t, index.scanRaw(ctx, remoteTestRead(t, block, &received), q, nil, func(r checkpoint.BlockRow) error {
		got = append(got, r)
		return nil
	}))
	if !slices.Equal(got, rows) {
		t.Fatalf("independent scan = %v", got)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("held scan returned %v", err)
	}
}

// scanRaw visits exact matches within one pinned run in (time, ordinal)
// order. A successful negative decision needs no remote body. Callers stage
// results until the complete scan succeeds.
func (index *remoteSearchIndex) scanRaw(ctx context.Context, read remoteSearchReadRange,
	q Query, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) error {
	lower := Position{Time: q.Start}
	strict := q.After != nil && !q.After.less(lower)
	if strict {
		lower = *q.After
	}
	grams, count := remoteRawWindows(q.Contains)
	source := remoteSearchReader{ctx: ctx, index: index, read: read, work: work}
	return index.scan(ctx, &source, lower.Time, q.End, work, func(g *remoteSearchGroup) (bool, error) {
		return remoteRawCandidate(g, grams[:count], work)
	}, func(key Position) bool { return !strict || lower.less(key) },
		func(row checkpoint.BlockRow) error {
			if strings.Contains(row.Row.Line, q.Contains) {
				return visit(row)
			}
			return nil
		})
}

func TestRemoteEventRunTypedPruning(t *testing.T) {
	epoch := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	account := row(epoch, 0, "type=ADD_USER acct=alice id=1000 auid=0 addr=192.0.2.8 res=success")
	block, metadata, reader, _ := remoteTestIndex(t, []checkpoint.BlockRow{account}, true)
	dir, err := os.Open(t.TempDir())
	requireOK(t, err)
	t.Cleanup(func() { requireOK(t, dir.Close()) })
	s := segment{name: "account", digest: sha256.Sum256(block), block: reader, lo: epoch, hi: epoch, archiveRows: 1}
	objects := &rangeTestStore{data: block, corrupt: -1}
	s.remote = makeArchiveRun(objects, &s, block)
	s.remote.search = archiveDiskSearch{
		Bytes: uint32(len(metadata)), PlainBytes: uint32(len(metadata)), Digest: sha256.Sum256(metadata),
	}
	requireOK(t, s.remote.search.publish(t.Context(), dir, s.name, nil, metadata))

	custom, err := ingest.CompileEventMappings([]byte(`{"mappings":[{"class_uid":3002,"pattern":"^custom$","fields":{"user.name":"local","status_id":1}}]}`))
	requireOK(t, err)
	for _, tc := range []struct {
		name      string
		uid       string
		useProbes bool
		projector *ingest.EventProjector
		wantRead  bool
	}{
		{name: "exact account", uid: "1000", useProbes: true, wantRead: true},
		{name: "other account UID", uid: "42", useProbes: true},
		{name: "posting only", uid: "42", wantRead: true},
		{name: "stale mapping", uid: "42", useProbes: true, projector: custom, wantRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := ingest.OCSFFilter{
				EventFilter: ingest.EventFilter{ClassUID: ingest.AccountChange, User: "alice"},
				UserUID:     tc.uid, ActivityID: ingest.CreateAccount,
			}
			ctx := t.Context()
			if tc.useProbes {
				ctx = WithRemoteEventFilter(ctx, filter)
			}
			objects.calls = nil
			work := store.NewQueryWork(ctx, 1<<20)
			scan := remoteEventScan{cache: archiveReadCache{ctx: ctx, work: work}, scratch: checkpoint.NewIndexedBlockScratch(work)}
			end := epoch.Add(time.Second)
			run := scan.eventRun(dir, &s, end, tc.projector)
			candidates, err := run.Candidates(ctx, filter.IndexKey(), epoch, end, work)
			requireOK(t, err)
			posting, ok, err := candidates.Next()
			requireOK(t, err)
			if ok != tc.wantRead || (len(objects.calls) != 0) != tc.wantRead {
				t.Fatalf("candidate=%v, range offsets=%v, want required read=%v", ok, objects.calls, tc.wantRead)
			}
			if ok {
				got, err := run.Load(posting, work)
				requireOK(t, err)
				if got != account.Row {
					t.Fatalf("loaded row = %+v, want %+v", got, account.Row)
				}
			}
		})
	}
}

func TestRemoteSearchKeepsVerifiedPrefixThroughGroupSeeks(t *testing.T) {
	epoch := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	const dataAt = remoteSearchCacheParts * remoteSearchRangeBytes
	rows := []checkpoint.BlockRow{row(epoch, 0, strings.Repeat("a", dataAt))}
	block, _, _, index := remoteTestIndex(t, rows, false)
	var received int
	read := remoteTestRead(t, block, &received)
	var reader remoteSearchReader
	reader.reset(t.Context(), index, read, nil)
	var b [1]byte
	for _, offset := range []int64{0, dataAt, 0, dataAt} {
		_, err := reader.ReadAt(b[:], offset)
		requireOK(t, err)
		if b[0] != block[offset] {
			t.Fatalf("byte at %d = %d, want %d", offset, b[0], block[offset])
		}
	}
	if want := remoteSearchRangeBytes + len(block) - dataAt; received != want {
		t.Fatalf("range bodies = %d bytes, want %d", received, want)
	}
	reader.reset(t.Context(), index, func(_ context.Context, _ [sha256.Size]byte, _, _ int64, dst []byte) error {
		copy(dst, block)
		dst[0] ^= 1
		return nil
	}, nil)
	if _, err := reader.ReadAt(b[:], 0); !errors.Is(err, store.ErrArchiveUnavailable) {
		t.Fatalf("new capture must reverify the prefix: %v", err)
	}
}
