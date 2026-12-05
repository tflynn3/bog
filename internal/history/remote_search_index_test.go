package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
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
	data, err := buildRemoteSearchIndex(t.Context(), block, source, nil, events)
	requireOK(t, err)
	index, err := openRemoteSearchIndex(data, sha256.Sum256(data), source, int64(len(block)), &reader)
	requireOK(t, err)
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
		rows[i] = row(epoch.Add(time.Duration(i/2)*time.Millisecond), uint64(i), strings.Repeat("unrelated worker message ", 7))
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
			requireOK(t, index.scanEvents(ctx, remoteTestRead(t, block, &received), epoch, end, filter, nil, nil,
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
	source, want := sha256.Sum256(block), sha256.Sum256(data)
	groupAt := binary.Size(remoteSearchHeader{}) + 2*sha256.Size
	for _, tc := range []struct {
		name, diagnostic string
		change           func([]byte)
		rehash           bool
	}{
		{"summary changed", "digest mismatch", func(b []byte) { b[len(b)-1] ^= 1 }, false},
		{"wrong source", "differs from placement", func(b []byte) { b[len(remoteSearchMagic)] ^= 1 }, true},
		{"bad row count", "invalid search group", func(b []byte) {
			const timeSize = 8 + 4
			binary.LittleEndian.PutUint32(b[groupAt+2*timeSize+8:], 2)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := bytes.Clone(data)
			tc.change(bad)
			expected := want
			if tc.rehash {
				expected = sha256.Sum256(bad)
			}
			if _, err := openRemoteSearchIndex(bad, expected, source, int64(len(block)), &reader); !errors.Is(err, ErrIntegrity) ||
				!strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("open modified index = %v", err)
			}
		})
	}
	index, err := openRemoteSearchIndex(data, want, source, int64(len(block)), &reader)
	requireOK(t, err)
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
	err = index.scanRaw(t.Context(), altered, q, nil, visit)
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
			requireOK(t, index.scanEvents(ctx, remoteTestRead(t, block, &received), epoch, epoch.Add(time.Second), filter, projector, nil,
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
