package main

import (
	"bytes"
	"crypto/sha256"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

func TestSSHAndHTTPSourceIPAcrossReplayAndRetainedUpgrade(t *testing.T) {
	dir := t.TempDir()
	row := func(i int, line string) store.Row {
		return store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Second), Line: line}
	}
	const ssh = "Jan  2 11:12:13 host sshd[42]: "
	password := row(3, ssh+"Accepted password for ana from 192.0.2.8 port 22 ssh2")
	web4 := row(1, `192.0.2.8 - - [02/Jan/2025:05:06:07 +0000] "GET /target HTTP/1.1" 404 42`)
	accepted := row(2, ssh+"Accepted publickey for ana from 2001:0DB8:0:0:0:0:0:8 port 22 ssh2: ED25519 SHA256:TF3K3SNLTS7k8BWvXckPPJ/LS8SzajXlzaxElnK2zZI")
	failed := row(3, ssh+"Failed publickey for invalid user ana from 2001:db8::8 port 22 ssh2")
	web6 := row(3, `FD00:0:0::8 - - [02/Jan/2025:05:06:07 +0000] "GET /target?trace=1 HTTP/1.1" 404 -`)
	badSSH := row(4, ssh+"Failed publickey for ana from 2001:db8:::8 port 22 ssh2")
	badHTTP := row(5, `2001:db8:::8 - - [02/Jan/2025:05:06:07 +0000] "GET /target HTTP/1.1" 404 42`)
	otherUser := row(2, ssh+"Accepted publickey for bob from 2001:db8::8 port 22 ssh2")
	otherPath := row(3, `fd00::8 - - [02/Jan/2025:05:06:07 +0000] "GET /other HTTP/1.1" 404 42`)
	otherCode := row(3, `fd00::8 - - [02/Jan/2025:05:06:07 +0000] "GET /target HTTP/1.1" 200 42`)

	// The first two rows are the only rows the previous mapper would index.
	retainedRows := []store.Row{password, web4, accepted, failed, web6, badSSH, badHTTP}
	suffixRows := []store.Row{otherUser, otherPath, otherCode}
	const bounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"
	const auth = "/events?" + bounds + "&class_uid=3002"
	const web = "/events?" + bounds + "&class_uid=4002"
	check := func(t *testing.T, h http.Handler) {
		t.Helper()
		for _, tc := range []struct {
			name, path string
			rows       []store.Row
		}{
			{"SSH class order", auth, []store.Row{accepted, otherUser, password, failed}},
			{"SSH IPv6 name and success", auth + "&src_endpoint.ip=2001:0DB8:0:0:0:0:0:8&user.name=ana&status_id=1", []store.Row{accepted}},
			{"SSH IPv6 name and failure", auth + "&src_endpoint.ip=2001:db8::8&user.name=ana&status_id=2", []store.Row{failed}},
			{"SSH IPv4", auth + "&src_endpoint.ip=192.0.2.8", []store.Row{password}},
			{"HTTP class order", web, []store.Row{web4, web6, otherPath, otherCode}},
			{"HTTP IPv6 path and code", web + "&src_endpoint.ip=fd00:0000:0000:0000:0000:0000:0000:0008&http_request.url.path=/target&http_response.code=404", []store.Row{web6}},
			{"HTTP IPv4 path and code", web + "&src_endpoint.ip=192.0.2.8&http_request.url.path=/target&http_response.code=404", []store.Row{web4}},
			{"IP nonmatch", auth + "&src_endpoint.ip=2001:db8::80", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				requireEvents(t, eventRequest(t, h, http.MethodGet, tc.path), tc.rows...)
			})
		}
		raw := eventRequest(t, h, http.MethodGet, "/query?"+bounds+"&contains=2001:db8:::8")
		if raw.Code != http.StatusOK {
			t.Fatalf("raw query = %d %q", raw.Code, raw.Body)
		}
		requireRawEventRows(t, raw.Body, []store.Row{badSSH, badHTTP})
	}

	if !t.Run("fresh ingest", func(t *testing.T) {
		_, h := eventServer(t, dir, 1<<20)
		for _, batch := range [][]store.Row{retainedRows, suffixRows} {
			if w := eventRequest(t, h, http.MethodPost, "/ingest", batch...); w.Code != http.StatusNoContent {
				t.Fatalf("ingest = %d %q", w.Code, w.Body)
			}
		}
		check(t, h)
		for _, tc := range []struct {
			value, message string
		}{
			{"2001:db8::/32", "expected an IPv4 or IPv6 address"},
			{"2001:db8:::8", "expected an IPv4 or IPv6 address"},
			{"::1&src_endpoint.ip=::1", "must appear only once"},
		} {
			w := eventRequest(t, h, http.MethodGet, auth+"&src_endpoint.ip="+tc.value)
			if w.Code != http.StatusBadRequest || w.Body.String() != "invalid src_endpoint.ip: "+tc.message+"\n" {
				t.Errorf("IP filter %q: %d %q", tc.value, w.Code, w.Body)
			}
		}
		if w := eventRequest(t, h, http.MethodPost, auth); w.Code != http.StatusMethodNotAllowed || w.Header().Get("Allow") != http.MethodGet {
			t.Fatalf("POST /events = %d %v %q", w.Code, w.Header(), w.Body)
		}
	}) || !t.Run("WAL replay and compaction", func(t *testing.T) {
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
	current := writePreSSHAndIPv6Sidecar(t, index)
	if !t.Run("previous sidecar rebuild and suffix replay", func(t *testing.T) {
		_, h := eventServer(t, dir, 1<<20)
		check(t, h)
	}) {
		return
	}
	rebuilt, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rebuilt, current) {
		t.Fatal("rebuilt sidecar differs from the index produced at compaction")
	}
}

func writePreSSHAndIPv6Sidecar(t *testing.T, path string) []byte {
	t.Helper()
	current, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const previous = "BOGEVT01AUDIT001"
	if len(current) != retainedEventHeaderSize+25*ingest.PostingSize+sha256.Size || !bytes.HasPrefix(current, []byte(retainedEventVersion)) {
		t.Fatalf("unexpected current sidecar in %s", path)
	}
	// Preserve the segment digest, order, and row locators for the IPv4
	// password and HTTP rows. Recompute the checksum for the old payload.
	previousBody := append([]byte(previous), current[len(retainedEventVersion):retainedEventDigestEnd]...)
	for postings := current[retainedEventHeaderSize : len(current)-sha256.Size]; len(postings) != 0; postings = postings[ingest.PostingSize:] {
		record := postings[:ingest.PostingSize]
		posting := ingest.DecodePosting(record)
		if posting.Ordinal < 2 && posting.Key&ingest.SourceIPKeyBit == 0 {
			previousBody = append(previousBody, record...)
		}
	}
	if len(previousBody) != len(previous)+sha256.Size+8*ingest.PostingSize {
		t.Fatal("previous sidecar should contain exactly eight postings")
	}
	digest := sha256.Sum256(previousBody)
	if err := os.WriteFile(path, append(previousBody, digest[:]...), 0600); err != nil {
		t.Fatal(err)
	}
	return current
}
