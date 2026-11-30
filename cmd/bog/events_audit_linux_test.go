package main

import (
	"crypto/sha256"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestAuditEventsAcrossWALReplayAndRetainedUpgrade(t *testing.T) {
	dir := t.TempDir()
	row := func(i int, line string) store.Row {
		return store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Second), Line: line}
	}
	missingIP := row(1, `type=USER_CMD msg=audit(9.1:1): uid=0 auid=1000 msg='cmd="sudo id" addr=? res=success'`)
	quoted := row(3, `type=USER_CMD msg=audit(9.1:2): uid=0 auid=1000 msg='cmd="sudo id" addr=2001:DB8::7 res=success'`)
	malformed := row(2, `type=USER_CMD msg=audit(9.1:3): uid=0 auid=1000 msg='cmd=malformed-hex addr=2001:db8::7 res=success'`)
	create := row(4, `type=ADD_USER msg=audit(9.1:4): uid=0 auid=1000 msg='id=1005 addr=192.0.2.7 res=success'`)
	legacy := eventTestRow(5, "/target")
	decoy := row(3, `type=USER_CMD msg=audit(9.1:5): uid=0 auid=999 msg='cmd="sudo id" addr=2001:db8::7 res=success'`)
	hex := row(3, `type=USER_CMD msg=audit(9.1:6): uid=0 auid=1000 msg='cmd=7375646f206964 addr=2001:0db8:0::7 res=success'`)
	remove := row(4, `type=DEL_USER msg=audit(9.1:7): uid=0 auid=1000 msg='acct="Ana" addr=2001:db8::7 res=failed'`)
	authWrongIP := row(6, `Jan 2 00:00:06 host sshd[42]: Accepted password for Ana from 192.0.2.1 port 4242 ssh2`)
	auth := row(6, `Jan 2 00:00:06 host sshd[42]: Accepted password for Ana from 192.0.2.7 port 4242 ssh2`)
	retainedRows := []store.Row{quoted, missingIP, malformed, create, legacy}
	suffixRows := []store.Row{decoy, hex, remove, authWrongIP, auth}
	const bounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"
	check := func(t *testing.T, h http.Handler) {
		t.Helper()
		const process = "/events?" + bounds + "&class_uid=1007"
		const account = "/events?" + bounds + "&class_uid=3001"
		const command = "&actor.user.uid=1000&process.cmd_line=sudo+id&status_id=1&src_endpoint.ip=2001:0DB8:0::7"
		requireEvents(t, eventRequest(t, h, http.MethodGet, process), missingIP, quoted, decoy, hex)
		requireEvents(t, eventRequest(t, h, http.MethodGet, process+command), quoted, hex)
		requireEvents(t, eventRequest(t, h, http.MethodGet, process+command+"&limit=1"), quoted)
		requireEvents(t, eventRequest(t, h, http.MethodGet, process+"&process.cmd_line=sudo"))
		requireEvents(t, eventRequest(t, h, http.MethodGet, account), create, remove)
		requireEvents(t, eventRequest(t, h, http.MethodGet, account+"&activity_id=1&user.uid=1005&status_id=1&src_endpoint.ip=192.0.2.7"), create)
		requireEvents(t, eventRequest(t, h, http.MethodGet, account+"&activity_id=6&user.name=Ana&status_id=2&actor.user.uid=1000&src_endpoint.ip=2001:db8::7"), remove)
		requireEvents(t, eventRequest(t, h, http.MethodGet, account+"&activity_id=6&user.name=ana"))
		requireEvents(t, eventRequest(t, h, http.MethodGet, "/events?"+bounds+"&class_uid=3002&user.name=Ana&status_id=1&src_endpoint.ip=192.0.2.7&limit=1"), auth)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL+"&src_endpoint.ip=192.0.2.6"), legacy)
		requireEvents(t, eventRequest(t, h, http.MethodGet, eventURL+"&src_endpoint.ip=192.0.2.7"))
		raw := eventRequest(t, h, http.MethodGet, "/query?"+bounds+"&contains=malformed-hex")
		if raw.Code != http.StatusOK {
			t.Fatalf("raw query = %d %q", raw.Code, raw.Body)
		}
		requireRawEventRows(t, raw.Body, []store.Row{malformed})
	}
	if !t.Run("committed frames", func(t *testing.T) {
		_, h := eventServer(t, dir, 1<<20)
		for _, batch := range [][]store.Row{retainedRows, suffixRows} {
			if w := eventRequest(t, h, http.MethodPost, "/ingest", batch...); w.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d %q", w.Code, w.Body)
			}
		}
		check(t, h)
	}) || !t.Run("replay and compact first frame", func(t *testing.T) {
		s, h := eventServer(t, dir, 1<<20)
		check(t, h)
		if err := s.compact(t.Context(), compactionJob{cutoff: uint64(len(retainedRows))}); err != nil {
			t.Fatal(err)
		}
		check(t, h)
	}) {
		return
	}

	files, err := filepath.Glob(filepath.Join(dir, "bog-segment-*.events"))
	if err != nil || len(files) != 1 {
		t.Fatalf("segment indexes = %v, %v", files, err)
	}
	index := files[0]
	writeLegacyEventSidecar(t, index)
	if !t.Run("rebuild old sidecar and replay suffix", func(t *testing.T) {
		_, h := eventServer(t, dir, 1<<20)
		check(t, h)
	}) {
		return
	}
	data, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	if version := ingest.EventIndexVersion + ingest.AuditProjectionVersion; len(data) < len(version) || string(data[:len(version)]) != version {
		t.Fatal("startup did not replace the old sidecar header")
	}
}

// Reconstruct a pre-audit sidecar for a segment containing both formats.
func writeLegacyEventSidecar(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const version = ingest.EventIndexVersion + ingest.AuditProjectionVersion
	const headerSize = len(version) + sha256.Size
	if len(data) < headerSize+sha256.Size || string(data[:len(version)]) != version {
		t.Fatalf("invalid current sidecar header in %s", path)
	}
	body := append([]byte(ingest.EventIndexVersion), data[len(version):headerSize]...)
	postings := data[headerSize : len(data)-sha256.Size]
	if len(postings)%ingest.PostingSize != 0 {
		t.Fatalf("invalid posting payload in %s", path)
	}
	processKey := (ingest.EventFilter{ClassUID: ingest.ProcessActivity}).IndexKey()
	accountKey := (ingest.EventFilter{ClassUID: ingest.AccountChange}).IndexKey()
	var kept, removed int
	for len(postings) != 0 {
		record := postings[:ingest.PostingSize]
		postings = postings[ingest.PostingSize:]
		key := ingest.DecodePosting(record).Key
		if key == processKey || key == accountKey {
			removed++
		} else {
			kept++
			body = append(body, record...)
		}
	}
	if kept != 4 || removed != 3 {
		t.Fatalf("legacy sidecar retained %d postings and removed %d audit postings", kept, removed)
	}
	digest := sha256.Sum256(body)
	if err := os.WriteFile(path, append(body, digest[:]...), 0600); err != nil {
		t.Fatal(err)
	}
}
