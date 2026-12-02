package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

const (
	retainedEventVersion    = ingest.EventIndexVersion + ingest.AuditProjectionVersion
	retainedEventDigestEnd  = len(retainedEventVersion) + sha256.Size
	retainedEventHeaderSize = retainedEventDigestEnd + sha256.Size
)

type retainedUpgradeEvent struct {
	store.Row
	event string
}

func TestMappedEventSidecarPreparedBeforeSelection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	projector, err := ingest.CompileEventMappings([]byte(shippedMappings))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	s, err := openRetainedWithProjector(ctx, dir, nil, projector)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	rows := []store.Row{
		{TS: eventEpoch, Line: "Jan  2 00:00:01 host sshd[42]: Accepted password for Bea from 192.0.2.7 port 4242 ssh2"},
		{TS: eventEpoch, Line: "local-auth user=Ana status=1 ip=2001:0DB8:0::7"},
	}
	if err := s.Append(encodeCheckpointBatch(t, rows), rows); err != nil {
		t.Fatal(err)
	}

	// Hold the WAL mutation lock so catalog installation cannot rebuild the
	// sidecar before the test inspects the output of successor preparation.
	gate := s.wal.BeginReplacement()
	done := make(chan error, 1)
	go func() { done <- s.compact(ctx, compactionJob{cutoff: uint64(len(rows))}) }()
	defer func() {
		gate.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("compact: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("compaction did not exit after releasing selection")
		}
	}()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var sidecar string
	for sidecar == "" {
		files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 1 {
			sidecar = files[0]
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for prepared sidecar: %v", ctx.Err())
		case <-tick.C:
		}
	}
	if _, err := os.Stat(filepath.Join(dir, wal.AuthorityName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("authority changed before WAL selection: %v", err)
	}
	data, err := os.ReadFile(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	identity := projector.MappingIdentity()
	if len(data) != retainedEventHeaderSize+10*ingest.PostingSize+sha256.Size ||
		!bytes.Equal(data[retainedEventDigestEnd:retainedEventHeaderSize], identity[:]) {
		t.Fatal("successor sidecar should contain the active identity and five postings per row")
	}
}

func TestRetainedEventMappingUpgrade(t *testing.T) {
	dir := t.TempDir()
	stamp := func(second int) time.Time {
		return eventEpoch.Add(time.Duration(second)*time.Second + 123*time.Nanosecond)
	}
	account := retainedUpgradeEvent{
		store.Row{TS: stamp(1), Line: `type=ADD_USER msg=audit(9.1:31): pid=31 uid=0 auid=1000 ses=4 msg='id=1001 addr=? res=success'`},
		`{"class_uid":3001,"activity_id":1,"status_id":1,"actor":{"user":{"uid":"1000"}},"user":{"uid":"1001"}}`,
	}
	web := retainedUpgradeEvent{
		store.Row{TS: stamp(2), Line: `192.0.2.8 - - [02/Jan/2026:00:00:02 +0000] "GET /old?trace=1 HTTP/1.1" 200 12`},
		`{"class_uid":4002,"src_endpoint":{"ip":"192.0.2.8"},"http_request":{"http_method":"GET","url":{"path":"/old"}},"http_response":{"code":200}}`,
	}
	ssh := retainedUpgradeEvent{
		store.Row{TS: stamp(3), Line: `Jan 2 00:00:03 host sshd[41]: Accepted publickey for ana from 192.0.2.8 port 4222 ssh2`},
		`{"class_uid":3002,"src_endpoint":{"ip":"192.0.2.8"},"user":{"name":"ana"},"status_id":1}`,
	}
	web6 := retainedUpgradeEvent{
		store.Row{TS: stamp(4), Line: `2001:db8::8 - - [02/Jan/2026:00:00:04 +0000] "GET /old?trace=2 HTTP/1.1" 200 13`},
		`{"class_uid":4002,"src_endpoint":{"ip":"2001:db8::8"},"http_request":{"http_method":"GET","url":{"path":"/old"}},"http_response":{"code":200}}`,
	}
	sshTail := retainedUpgradeEvent{
		store.Row{TS: stamp(3), Line: `Jan 2 00:00:03 host sshd[42]: Accepted publickey for ana from 2001:db8::8 port 4223 ssh2`},
		`{"class_uid":3002,"src_endpoint":{"ip":"2001:db8::8"},"user":{"name":"ana"},"status_id":1}`,
	}
	accountTail := retainedUpgradeEvent{
		store.Row{TS: stamp(1), Line: `type=DEL_USER msg=audit(9.1:32): uid=0 auid=1000 msg='acct="ana" addr=192.0.2.8 res=failed'`},
		`{"class_uid":3001,"activity_id":6,"status_id":2,"src_endpoint":{"ip":"192.0.2.8"},"actor":{"user":{"uid":"1000"}},"user":{"name":"ana"}}`,
	}
	raw := store.Row{TS: stamp(5), Line: `type=USER_CMD msg=audit(9.1:33): uid=0 auid=1000 msg='cmd=XYZ res=success'`}
	retainedRows := []store.Row{web.Row, account.Row, ssh.Row, web6.Row, raw}
	tailRows := []store.Row{sshTail.Row, accountTail.Row}
	wantRaw := []store.Row{account.Row, accountTail.Row, web.Row, ssh.Row, sshTail.Row, web6.Row, raw}
	var manifest, tail string
	if !t.Run("checkpoint and commit suffix", func(t *testing.T) {
		s, h := eventServer(t, dir, 1<<20)
		if w := eventRequest(t, h, http.MethodPost, "/ingest", retainedRows...); w.Code != http.StatusNoContent {
			t.Fatalf("checkpoint ingest = %d %q", w.Code, w.Body)
		}
		if err := s.compact(t.Context(), compactionJob{cutoff: uint64(len(retainedRows))}); err != nil {
			t.Fatal(err)
		}
		if w := eventRequest(t, h, http.MethodPost, "/ingest", tailRows...); w.Code != http.StatusNoContent {
			t.Fatalf("suffix ingest = %d %q", w.Code, w.Body)
		}
		a, err := s.wal.ReadAuthority()
		if err != nil {
			t.Fatal(err)
		}
		if a.NextOrdinal != uint64(len(retainedRows)) || a.CommittedOrdinal != uint64(len(wantRaw)) {
			t.Fatalf("unexpected checkpoint and committed ordinals: %+v", a)
		}
		manifest, tail = s.manifest, a.Tail
	}) {
		return
	}

	indexes, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
	if err != nil || len(indexes) != 1 {
		t.Fatalf("segment sidecars = %v, %v", indexes, err)
	}
	index := indexes[0]
	read := func(t *testing.T, path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	segment := strings.TrimSuffix(index, ".events")
	snapshot := make(map[string][]byte)
	for _, path := range []string{segment, filepath.Join(dir, manifest), filepath.Join(dir, tail), filepath.Join(dir, wal.AuthorityName)} {
		snapshot[path] = read(t, path)
	}
	digest := sha256.Sum256(snapshot[segment])
	legacy := retainedUpgradeLegacyPostings(t, snapshot[segment], web.Row)
	current := read(t, index)
	var projector *ingest.EventProjector
	identity := projector.MappingIdentity()
	if len(current) < retainedEventHeaderSize+sha256.Size ||
		!bytes.HasPrefix(current, []byte(retainedEventVersion)) ||
		!bytes.Equal(current[len(retainedEventVersion):retainedEventDigestEnd], digest[:]) ||
		!bytes.Equal(current[retainedEventDigestEnd:retainedEventHeaderSize], identity[:]) {
		t.Fatal("invalid built-in event sidecar header")
	}
	checksumAt := len(current) - sha256.Size
	checksum := sha256.Sum256(current[:checksumAt])
	if !bytes.Equal(current[checksumAt:], checksum[:]) {
		t.Fatal("sidecar checksum should cover the entire header and posting payload")
	}

	check := func(t *testing.T) {
		t.Helper()
		_, h := eventServer(t, dir, 1<<20)
		if w := eventRequest(t, h, http.MethodGet, "/healthz"); w.Code != http.StatusOK {
			t.Fatalf("health = %d %q", w.Code, w.Body)
		}
		requireRetainedUpgradeRaw(t, h, wantRaw)
		for _, query := range []struct {
			filters string
			want    []retainedUpgradeEvent
		}{
			{"class_uid=3001", []retainedUpgradeEvent{account, accountTail}},
			{"class_uid=3001&user.uid=1001", []retainedUpgradeEvent{account}},
			{"class_uid=3001&user.uid=1001&src_endpoint.ip=192.0.2.8", nil},
			{"class_uid=3001&activity_id=6&user.name=ana&src_endpoint.ip=192.0.2.8", []retainedUpgradeEvent{accountTail}},
			{"class_uid=4002&http_request.url.path=/old&http_response.code=200&src_endpoint.ip=192.0.2.8", []retainedUpgradeEvent{web}},
			{"class_uid=4002&http_request.url.path=/old&http_response.code=200&src_endpoint.ip=2001:0DB8:0::8", []retainedUpgradeEvent{web6}},
			{"class_uid=3002&user.name=ana", []retainedUpgradeEvent{ssh, sshTail}},
			{"class_uid=3002&user.name=ana&status_id=1&src_endpoint.ip=192.0.2.8", []retainedUpgradeEvent{ssh}},
			{"class_uid=3002&user.name=ana&status_id=1&src_endpoint.ip=2001:0DB8:0::8", []retainedUpgradeEvent{sshTail}},
		} {
			requireRetainedUpgradeEvents(t, h, query.filters, query.want)
		}
	}

	for _, tc := range []struct {
		name, version  string
		currentPayload bool
	}{
		{"v2.1.0", "BOGEVT01", false},
		{"previous posting version", "BOGEVT01" + ingest.AuditProjectionVersion, false},
		{"previous audit revision", ingest.EventIndexVersion + "AUDIT000", false},
		{"header without mapping identity", retainedEventVersion, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sidecar bytes.Buffer
			sidecar.WriteString(tc.version)
			sidecar.Write(digest[:])
			if tc.currentPayload {
				sidecar.Write(current[retainedEventHeaderSize : len(current)-sha256.Size])
			} else if err := ingest.WritePostings(&sidecar, legacy); err != nil {
				t.Fatal(err)
			}
			checksum := sha256.Sum256(sidecar.Bytes())
			sidecar.Write(checksum[:])
			if err := os.WriteFile(index, sidecar.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}

			if !t.Run("rebuild and replay", check) {
				return
			}
			rebuilt := read(t, index)
			if !bytes.Equal(rebuilt, current) {
				t.Fatal("rebuilt sidecar differs from the current checkpoint index")
			}
			before, err := os.Stat(index)
			if err != nil {
				t.Fatal(err)
			}
			if !t.Run("reuse and replay", check) {
				return
			}
			after, err := os.Stat(index)
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(before, after) || !bytes.Equal(read(t, index), rebuilt) {
				t.Fatal("reopening changed the current sidecar")
			}
			for path, want := range snapshot {
				if !bytes.Equal(read(t, path), want) {
					t.Errorf("upgrade changed retained authority artifact %s", filepath.Base(path))
				}
			}
		})
	}
}

// The IPv4 HTTP row is the only checkpointed row recognized by v2.1.0.
// Derive its posting locators from the segment, independent of the new index.
func retainedUpgradeLegacyPostings(t *testing.T, segment []byte, web store.Row) []ingest.Posting {
	t.Helper()
	block, err := checkpoint.OpenBlock(segment)
	if err != nil {
		t.Fatal(err)
	}
	var scratch checkpoint.BlockScratch
	var postings []ingest.Posting
	if err := block.Walk(t.Context(), segment, &scratch, func(pos checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) error {
		if row.Time.Equal(web.TS) && string(line) == web.Line {
			offset, skip := pos.Coordinates()
			legacy := ingest.Event{ClassUID: 4002, Code: 200, Path: "/old"}
			postings = ingest.AppendPostings(postings, legacy, row.Time, row.Ordinal, offset, skip, 0)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(postings) != 4 {
		t.Fatalf("legacy IPv4 HTTP postings = %d, want 4", len(postings))
	}
	ingest.SortPostings(postings)
	return postings
}

const retainedUpgradeBounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"

func requireRetainedUpgradeRaw(t *testing.T, h http.Handler, rows []store.Row) {
	t.Helper()
	const base = "/query?" + retainedUpgradeBounds + "&limit=2"
	paging := "&page=1"
	for at := 0; at < len(rows); at += 2 {
		end := min(at+2, len(rows))
		w := eventRequest(t, h, http.MethodGet, base+paging)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/x-ndjson" {
			t.Fatalf("raw page at row %d = %d %v %q", at, w.Code, w.Header(), w.Body)
		}
		requireRawEventRows(t, w.Body, rows[at:end])
		cursor := w.Header().Get("Bog-Next-Cursor")
		if (cursor != "") != (end < len(rows)) {
			t.Fatalf("raw cursor after %d of %d rows = %q", end, len(rows), cursor)
		}
		paging = "&cursor=" + url.QueryEscape(cursor)
	}
}

func requireRetainedUpgradeEvents(t *testing.T, h http.Handler, filters string, want []retainedUpgradeEvent) {
	t.Helper()
	w := eventRequest(t, h, http.MethodGet, "/events?"+retainedUpgradeBounds+"&"+filters)
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/x-ndjson" || w.Header().Get("Bog-Next-Cursor") != "" {
		t.Fatalf("events %s = %d %v %q", filters, w.Code, w.Header(), w.Body)
	}
	dec := json.NewDecoder(w.Body)
	for i, row := range want {
		var got struct {
			store.Row
			Event map[string]any `json:"event"`
		}
		if err := dec.Decode(&got); err != nil {
			t.Fatalf("decode %s row %d: %v", filters, i, err)
		}
		if got.Row != row.Row {
			t.Fatalf("events %s raw row %d = %+v, want %+v", filters, i, got.Row, row.Row)
		}
		var event map[string]any
		if err := json.Unmarshal([]byte(row.event), &event); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.Event, event) {
			t.Fatalf("events %s row %d = %v, want %v", filters, i, got.Event, event)
		}
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		t.Fatalf("events %s after %d rows: want EOF, got %v", filters, len(want), err)
	}
}
