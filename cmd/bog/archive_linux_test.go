package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestStandaloneArchiveRollover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	binary := buildPackedBog(t, ctx, "../..")
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	for _, rawOnly := range []bool{true, false} {
		t.Run(map[bool]string{true: "raw only", false: "typed events"}[rawOnly], func(t *testing.T) {
			first, second := 12_000, 24_000
			if os.Getenv("BOG_ARCHIVE_RELEASE_SCALE") == "1" {
				first, second = 120_000, 240_000
				if !rawOnly {
					first, second = 160_000, 164_000
				}
			}
			testArchiveRollover(t, ctx, binary, rawOnly, first, second)
		})
	}
}

func testArchiveRollover(t *testing.T, ctx context.Context, binary string, rawOnly bool, first, second int) {
	t.Helper()
	dir := privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 4 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	var flags []string
	if rawOnly {
		flags = []string{"-ocsf=false"}
	}
	boot := func() *child {
		startup, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, addr.String(), "", flags...)
		waitForCrashTestHealth(t, startup, client, p, addr.Port)
		client.expectResponseContext(t, startup, http.MethodGet, "/ready", "", http.StatusOK)
		return p
	}
	status := func() checkpointStatus {
		h, b := client.expectResponseContext(t, ctx, http.MethodGet, "/checkpointz", "", http.StatusOK)
		return decodeCheckpointStatus(t, h, b)
	}
	waitArchive := func(want int) checkpointStatus {
		var current checkpointStatus
		waitPackedCondition(t, ctx, func() bool {
			current = status()
			return current.ArchivedRows == uint64(want)
		})
		if current.Rows != uint64(want) || current.ArchiveCount == 0 || current.OldestArchiveID == "" {
			t.Fatalf("invalid archive status: %+v", current)
		}
		return current
	}

	bounds := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339)},
		"end":   {packedJourneyStart.Add(24 * time.Hour).Format(time.RFC3339)},
	}
	query := func(path string, args url.Values, code int) (http.Header, []byte) {
		values := make(url.Values, len(bounds)+len(args))
		for k, v := range bounds {
			values[k] = v
		}
		for k, v := range args {
			values[k] = v
		}
		return client.expectResponseContext(t, ctx, http.MethodGet, path+"?"+values.Encode(), "", code)
	}
	rawMatches := func(want []store.Row) {
		_, b := query("/query", url.Values{"contains": {"rollprobe"}, "limit": {"5"}}, http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(b), want)
	}

	rows := make([]store.Row, second+2)
	for i := range rows {
		rows[i] = archiveFixtureRow(i, rawOnly, i < 2 || i >= second)
	}
	typedMatches := func(includeNew, checkMisses bool) {
		if rawOnly {
			return
		}
		for fixture := range 2 {
			params, field := archiveEventProbe(fixture)
			want := []store.Row{rows[fixture]}
			if includeNew {
				want = append(want, rows[second+fixture])
			}
			_, result := query("/events", params, http.StatusOK)
			requireEventRows(t, bytes.NewReader(result), want...)
			if checkMisses {
				params.Set(field, params.Get(field)+"x")
				_, result = query("/events", params, http.StatusOK)
				requireEventRows(t, bytes.NewReader(result))
			}
		}
	}
	p := boot()
	archiveIngestWave(t, ctx, addr.String(), rows[:first], nil)
	oldest := waitArchive(first)
	rawMatches(rows[:2])
	typedMatches(false, false)
	archiveIngestWave(t, ctx, addr.String(), rows[first:second], func() {
		rawMatches(rows[:2])
		typedMatches(false, false)
	})
	rolled := waitArchive(second)
	if rolled.ArchiveCount <= oldest.ArchiveCount || rolled.OldestArchiveID != oldest.OldestArchiveID {
		t.Fatalf("archive rollover changed oldest or did not add an archive: before %+v, after %+v", oldest, rolled)
	}
	client.expectResponseContext(t, ctx, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(rows[second:])), http.StatusNoContent)
	want := slices.Concat(rows[:2], rows[second:])
	check := func() {
		rawMatches(want)
		if rawOnly {
			h, b := query("/events", url.Values{"class_uid": {"3002"}}, http.StatusForbidden)
			if h.Get("Content-Type") != "text/plain; charset=utf-8" || string(b) != "OCSF disabled\n" {
				t.Fatalf("disabled events: %v %q", h, b)
			}
			client.expectResponseContext(t, ctx, http.MethodGet, "/events", "", http.StatusBadRequest)
			h, b = client.expectResponseContext(t, ctx, http.MethodPost, "/events", "", http.StatusMethodNotAllowed)
			if h.Get("Allow") != "GET" || len(b) != 0 {
				t.Fatalf("event method rejection: %v %q", h, b)
			}
			return
		}
		typedMatches(true, true)
	}
	check()
	if current := status(); current.ArchivedRows != uint64(second) {
		t.Fatalf("tail was expected to be searchable without sealing: %+v", current)
	}
	checkPackedVmHWM(t, p, 65_536)
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))

	p = boot()
	current := status()
	if current.OldestArchiveID != rolled.OldestArchiveID || current.ArchiveCount < rolled.ArchiveCount {
		t.Fatalf("archive changed on restart: before %+v, after %+v", rolled, current)
	}
	check()
	params := url.Values{"page": {"1"}, "limit": {"1000"}}
	next := 0
	for {
		h, b := query("/query", params, http.StatusOK)
		page, err := store.Decode(b)
		requireCheckpointOK(t, err)
		if len(page) == 0 || len(page) > len(rows)-next || !slices.Equal(page, rows[next:next+len(page)]) {
			t.Fatalf("raw pagination diverged at row %d (page contains %d)", next, len(page))
		}
		next += len(page)
		cursor := h.Get("Bog-Next-Cursor")
		if cursor == "" {
			break
		}
		params.Del("page")
		params.Set("cursor", cursor)
	}
	if next != len(rows) {
		t.Fatalf("raw pagination returned %d of %d rows", next, len(rows))
	}
	checkPackedVmHWM(t, p, 65_536)
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
	if rawOnly {
		files, err := os.ReadDir(dir)
		requireCheckpointOK(t, err)
		for _, entry := range files {
			name := entry.Name()
			if strings.HasSuffix(name, ".events") || strings.HasSuffix(name, ".projected") {
				t.Fatalf("raw-only storage created event sidecar %q", filepath.Join(dir, name))
			}
		}
	}
}

func archiveEventProbe(fixture int) (url.Values, string) {
	params := url.Values{"status_id": {"1"}, "limit": {"3"}}
	if fixture == 0 {
		params.Set("class_uid", "3002")
		params.Set("user.name", "rollprobe")
		return params, "user.name"
	}
	params.Set("class_uid", "1007")
	params.Set("process.cmd_line", "stat /var/lib/rollprobe")
	return params, "process.cmd_line"
}

func archiveFixtureRow(i int, rawOnly, match bool) store.Row {
	sum := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
	ip := fmt.Sprintf("10.%d.%d.%d", sum[0], sum[1], sum[2])
	value := fmt.Sprintf("u%x", sum[:8])
	if match {
		ip, value = "192.0.2.8", "rollprobe"
	}
	var line string
	switch {
	case rawOnly && !match && i%2 == 0:
		line = fmt.Sprintf("level=warn service=api request_id=%s tenant=%d path=/v%d/orders/%d ms=%d", value, sum[0], sum[2]%32, sum[1], sum[2])
	case rawOnly && !match:
		line = fmt.Sprintf("Jan 2 00:00:00 host%d kernel: device %s rejected block %d at sector %d", sum[2]%32, value, sum[0], sum[1])
	case rawOnly || i%2 == 0:
		line = fmt.Sprintf("Jan 2 00:00:00 host sshd[%d]: Accepted publickey for %s from %s port 2222 ssh2", sum[0], value, ip)
	default:
		line = fmt.Sprintf("type=USER_CMD msg=audit(1767312000.001:%d): uid=0 auid=%d msg='cmd=\"stat /var/lib/%s\" addr=%s res=success'", i, sum[0], value, ip)
	}
	return store.Row{TS: packedJourneyStart.Add(time.Duration(i) * time.Millisecond), Line: line}
}

func archiveIngestWave(t *testing.T, ctx context.Context, addr string, rows []store.Row, during func()) {
	t.Helper()
	const writers, batchSize = 8, 500
	var failures [writers]error
	var group sync.WaitGroup
	for worker := range writers {
		group.Go(func() {
			client := &http.Client{Transport: &http.Transport{}, Timeout: 4 * time.Second}
			defer client.CloseIdleConnections()
			for first := worker * batchSize; first < len(rows); first += writers * batchSize {
				batch := rows[first:min(first+batchSize, len(rows))]
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/ingest", bytes.NewReader(encodePackedJourneyBatch(batch)))
				if err != nil {
					failures[worker] = err
					return
				}
				response, err := client.Do(req)
				if err != nil {
					failures[worker] = err
					return
				}
				body, readErr := io.ReadAll(io.LimitReader(response.Body, 4096))
				if err := errors.Join(readErr, response.Body.Close()); err != nil {
					failures[worker] = err
					return
				}
				if response.StatusCode != http.StatusNoContent {
					failures[worker] = fmt.Errorf("ingest batch at %s returned %s %q", batch[0].TS, response.Status, body)
					return
				}
			}
		})
	}
	defer group.Wait()
	if during != nil {
		during()
	}
	group.Wait()
	requireCheckpointOK(t, errors.Join(failures[:]...))
}
