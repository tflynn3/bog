package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

func TestPackedCheckpointV80ArchiveUpgradeCrash(t *testing.T) {
	const baselineCommit = "814789a1d1513ef059edf9dfbd12417124a1ed8c"
	const repoRoot = "../.."
	build, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	lookup := exec.CommandContext(build, "git", "-C", repoRoot, "cat-file", "--batch-check=%(objecttype)")
	lookup.Stdin = strings.NewReader(baselineCommit + "^{commit}\n")
	out, err := lookup.CombinedOutput()
	if err != nil {
		t.Fatalf("look up v8.0 sources: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "commit" {
		t.Skipf("requires local v8.0 commit %s: %s", baselineCommit, out)
	}
	baselineDir := t.TempDir()
	archive := filepath.Join(t.TempDir(), "v8.0.tar")
	for _, cmd := range []*exec.Cmd{
		exec.CommandContext(build, "git", "-C", repoRoot, "archive", "--output="+archive, baselineCommit),
		exec.CommandContext(build, "tar", "-xf", archive, "-C", baselineDir),
	} {
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("prepare v8.0 sources: %v\n%s", err, out)
		}
	}
	old := buildPackedBog(t, build, baselineDir)
	current := buildPackedBog(t, build, repoRoot)
	cancelBuild()

	t.Setenv("BOG_CAPACITY_CONTROL", "")
	dir := privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Transport = &http.Transport{}
	client.http.Timeout = 3 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	const waveRows = 48_000
	const recoveredRows = 96_003
	want := make([]store.Row, 2*waveRows, 2*waveRows+3)
	for i := range want {
		hash := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
		want[i] = store.Row{
			TS:   packedJourneyStart.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("worker batch=%d req=%x payload=  café\t0X000a  ", i, hash),
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	start := func(executable string) *child {
		p := startChildWithReapTimeout(t, time.Second, executable, dir, addr.String(), "", "-ocsf=false")
		waitArchiveStartup(t, ctx, client, p, addr.Port)
		return p
	}
	ingest := func(first, end int) checkpointStatus {
		covered, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		for i := first; i < end; i += 500 {
			client.expectResponseContext(t, covered, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(want[i:i+500])), http.StatusNoContent)
		}
		return waitArchiveCoverage(t, covered, client, uint64(end))
	}

	p := start(old)
	first := ingest(0, waveRows)
	verifyPackedSegmentVersions(t, dir, []uint32{5})
	stopArchiveCheck(t, p)
	client.http.CloseIdleConnections()
	p = start(current)
	if opened := archiveCheckStatus(t, ctx, client); opened.Rows != first.Rows || opened.ArchiveCount != first.ArchiveCount ||
		opened.OldestArchiveID != first.OldestArchiveID || opened.StoredBytes != first.StoredBytes {
		t.Fatalf("v8.0 checkpoint changed on upgrade: before %+v, after %+v", first, opened)
	}
	mixed := ingest(waveRows, 2*waveRows)
	if mixed.OldestArchiveID != first.OldestArchiveID || mixed.ArchiveCount <= first.ArchiveCount {
		t.Fatalf("upgrade did not extend the v8.0 archives: before %+v, after %+v", first, mixed)
	}
	verifyPackedSegmentVersions(t, dir, []uint32{5, 6})

	stamp := packedJourneyStart.Add(time.Millisecond)
	// Exercise the standalone commit path used when a raw reader is active.
	warm := url.Values{
		"start": {stamp.Format(time.RFC3339Nano)},
		"end":   {stamp.Add(time.Millisecond).Format(time.RFC3339Nano)},
	}
	_, priorBody := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+warm.Encode(), "", http.StatusOK)
	prior, err := store.Decode(priorBody)
	requireCheckpointOK(t, err)
	if !slices.Equal(prior, want[1:2]) {
		t.Fatalf("warm upgrade query = %+v, want %+v", prior, want[1:2])
	}
	late := []store.Row{{TS: stamp, Line: "  雪\t0007 "}, {TS: stamp, Line: "  雪\t0007 "}, {TS: stamp, Line: "雪 \"07\""}}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", bytes.NewReader(encodePackedJourneyBatch(late)))
	requireCheckpointOK(t, err)
	response, err := client.http.Do(request)
	requireCheckpointOK(t, err)
	if response.StatusCode != http.StatusNoContent {
		body := serviceResponse(t, response)
		t.Fatalf("late ingest returned %d: %q", response.StatusCode, body)
	}
	err = p.signalAndWait(t, syscall.SIGKILL, 2*time.Second)
	requireCheckpointOK(t, response.Body.Close())
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("expected SIGKILL: %v", err)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL: %v", exit)
	}

	client.http.CloseIdleConnections()
	p = start(current)
	restarted := archiveCheckStatus(t, ctx, client)
	if restarted.OldestArchiveID != mixed.OldestArchiveID || restarted.ArchiveCount < mixed.ArchiveCount ||
		(restarted.Rows != mixed.Rows && restarted.Rows != recoveredRows) {
		t.Fatalf("restart lost the mixed archive generation: before %+v, after %+v", mixed, restarted)
	}
	want = append(want, late...)
	slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	bounds := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339Nano)},
		"end":   {packedJourneyStart.Add(96 * time.Second).Format(time.RFC3339Nano)},
	}
	query := "/query?" + bounds.Encode() + "&limit=1000"
	position := "&page=1"
	cursors := make(map[string]struct{})
	at := 0
	for {
		h, b := client.expectResponseContext(t, ctx, http.MethodGet, query+position, "", http.StatusOK)
		page, err := store.Decode(b)
		requireCheckpointOK(t, err)
		if len(page) == 0 || len(page) > min(1000, len(want)-at) {
			t.Fatalf("query page at %d has %d rows", at, len(page))
		}
		for i, row := range page {
			if row != want[at+i] {
				t.Fatalf("row %d = %+v, want %+v", at+i, row, want[at+i])
			}
		}
		at += len(page)
		cursor := h.Get("Bog-Next-Cursor")
		if cursor == "" {
			break
		}
		if _, seen := cursors[cursor]; seen {
			t.Fatalf("repeated query cursor after %d rows", at)
		}
		cursors[cursor] = struct{}{}
		position = "&cursor=" + url.QueryEscape(cursor)
	}
	if at != recoveredRows {
		t.Fatalf("walked %d rows, want %d", at, recoveredRows)
	}
	t.Logf("recovered %d exact rows across %d pages", at, len(cursors)+1)
	bounds.Set("class_uid", "3002")
	_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+bounds.Encode(), "", http.StatusForbidden)
	if string(body) != "OCSF disabled\n" {
		t.Fatalf("disabled events body = %q", body)
	}
	stopArchiveCheck(t, p)
}
