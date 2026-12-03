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
	if err := exec.CommandContext(build, "git", "-C", repoRoot, "cat-file", "-e", baselineCommit+"^{commit}").Run(); err != nil {
		t.Skipf("requires local v8.0 commit %s: %v", baselineCommit, err)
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
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	dir := privateDataDir(t)
	addr, client := startupTestAddress(t)
	client.http.Transport = &http.Transport{}
	client.http.Timeout = 3 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	start := func(executable string) *child {
		boot, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		p := startChildWithReapTimeout(t, 2*time.Second, executable, dir, addr.String(), "", "-ocsf=false")
		waitForCrashTestHealth(t, boot, client, p, addr.Port)
		client.expectResponseContext(t, boot, http.MethodGet, "/ready", "", http.StatusOK)
		return p
	}
	const waveRows = 48_000
	want := make([]store.Row, 2*waveRows, 2*waveRows+3)
	for i := range want {
		hash := sha256.Sum256(strconv.AppendInt(nil, int64(i), 10))
		want[i] = store.Row{
			TS:   packedJourneyStart.Add(time.Duration(i) * time.Millisecond),
			Line: fmt.Sprintf("worker batch=%d req=%x payload= café\t0X000a ", i, hash),
		}
	}
	ingest := func(first, end int) {
		covered, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		for i := first; i < end; i += 500 {
			client.expectResponseContext(t, covered, http.MethodPost, "/ingest", string(encodePackedJourneyBatch(want[i:i+500])), http.StatusNoContent)
		}
		waitPackedCondition(t, covered, func() bool {
			h, b := client.expectResponseContext(t, covered, http.MethodGet, "/checkpointz", "", http.StatusOK)
			status := decodeCheckpointStatus(t, h, b)
			return status.Rows == uint64(end) && status.ArchiveCount > 0
		})
	}

	p := start(old)
	ingest(0, waveRows)
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
	p = start(current)
	ingest(waveRows, 2*waveRows)
	verifyPackedSegmentVersions(t, dir, []uint32{5, 6})

	stamp := packedJourneyStart.Add(time.Millisecond)
	late := []store.Row{{TS: stamp, Line: " 雪\t0007 "}, {TS: stamp, Line: " 雪\t0007 "}, {TS: stamp, Line: "雪 \"07\""}}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.base+"/ingest", bytes.NewReader(encodePackedJourneyBatch(late)))
	requireCheckpointOK(t, err)
	response, err := client.http.Do(request)
	requireCheckpointOK(t, err)
	if response.StatusCode != http.StatusNoContent {
		response.Body.Close()
		t.Fatalf("late ingest returned %d", response.StatusCode)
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

	p = start(current)
	want = append(want, late...)
	slices.SortStableFunc(want, func(a, b store.Row) int { return a.TS.Compare(b.TS) })
	params := url.Values{
		"start": {packedJourneyStart.Format(time.RFC3339Nano)},
		"end":   {packedJourneyStart.Add(96 * time.Second).Format(time.RFC3339Nano)},
		"page":  {"1"}, "limit": {"1000"},
	}
	at := 0
	for {
		h, b := client.expectResponseContext(t, ctx, http.MethodGet, "/query?"+params.Encode(), "", http.StatusOK)
		page, err := store.Decode(b)
		requireCheckpointOK(t, err)
		if len(page) == 0 || len(page) > len(want)-at {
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
		params.Del("page")
		params.Set("cursor", cursor)
	}
	if at != len(want) {
		t.Fatalf("walked %d rows, want %d", at, len(want))
	}
	params.Del("cursor")
	params.Set("class_uid", "3002")
	_, body := client.expectResponseContext(t, ctx, http.MethodGet, "/events?"+params.Encode(), "", http.StatusForbidden)
	if string(body) != "OCSF disabled\n" {
		t.Fatalf("disabled events body = %q", body)
	}
	requireCheckpointOK(t, p.signalAndWait(t, syscall.SIGTERM, 4*time.Second))
}
