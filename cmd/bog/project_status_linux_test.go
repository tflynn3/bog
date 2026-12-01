package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/readiness"
	"bog/internal/store"
	"bog/internal/wal"
)

func TestInstallationStatusProvider(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dir.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, tc := range []struct {
		name          string
		first, second bool
		fenced        bool
		probeFailure  bool
		wantWrites    httpapi.WriteStatus
		wantRaw       httpapi.RawSearchStatus
		wantEvents    httpapi.EventSearchStatus
	}{
		{"ready", true, true, false, false, httpapi.WriteReady, httpapi.RawSearchReady, httpapi.EventSearchReady},
		{"partial", false, true, false, false, httpapi.WriteNotReady, httpapi.RawSearchReady, httpapi.EventSearchPartial},
		{"all recovering", false, false, false, false, httpapi.WriteNotReady, httpapi.RawSearchReady, httpapi.EventSearchRecovering},
		{"fenced", true, true, true, false, httpapi.WriteNotReady, httpapi.RawSearchNotReady, httpapi.EventSearchPartial},
		{"measurements unavailable", true, true, false, true, httpapi.WriteNotReady, httpapi.RawSearchReady, httpapi.EventSearchReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := &retained{wal: new(wal.Log)}, &retained{wal: new(wal.Log)}
			a.eventIndexReady.Store(tc.first)
			b.eventIndexReady.Store(tc.second)
			if tc.fenced {
				a.wal.Fence(syscall.EIO)
			}
			fsCalls, rssCalls := 0, 0
			provider := newInstallationStatusProvider([]*retained{a, b}, nil, nil, func() (readiness.FilesystemObservation, error) {
				fsCalls++
				if tc.probeFailure {
					return readiness.FilesystemObservation{}, syscall.EIO
				}
				return readiness.ObserveFilesystem(dir)
			}, func() (uint64, error) {
				rssCalls++
				if tc.probeFailure {
					return 0, syscall.EIO
				}
				return 4096, nil
			})
			got, err := provider(t.Context())
			if err != nil || fsCalls != 1 || rssCalls != 1 {
				t.Fatalf("snapshot = %+v, %v with %d filesystem and %d RSS probes", got, err, fsCalls, rssCalls)
			}
			if got.WriteStatus != tc.wantWrites || got.RawSearchStatus != tc.wantRaw ||
				got.EventSearchStatus != tc.wantEvents || got.ResidentMemoryBudgetBytes != 268435456 {
				t.Fatalf("snapshot = %+v, want %s/%s/%s with a 256 MiB budget", got, tc.wantWrites, tc.wantRaw, tc.wantEvents)
			}
			if tc.probeFailure {
				if got.FilesystemAvailableBytes != nil || got.ResidentMemoryBytes != nil {
					t.Fatalf("failed measurements were present: %+v", got)
				}
			} else if got.FilesystemAvailableBytes == nil || *got.FilesystemAvailableBytes == 0 ||
				got.ResidentMemoryBytes == nil || *got.ResidentMemoryBytes != 4096 {
				t.Fatalf("missing or invalid measurements: %+v", got)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := provider(ctx); !errors.Is(err, context.Canceled) || fsCalls != 1 || rssCalls != 1 {
				t.Fatalf("canceled snapshot: %v with %d filesystem and %d RSS probes", err, fsCalls, rssCalls)
			}
		})
	}
}

func TestInstallationStatusProjectAdmissionSnapshots(t *testing.T) {
	writes, searches := newProjectGates(projectConfig{
		ids: []string{"a", "b"},
		options: map[string]projectOptions{
			"a": {WriteConcurrency: 1, SearchConcurrency: 2},
		},
	})
	provider := newInstallationStatusProvider(nil, writes, searches, func() (readiness.FilesystemObservation, error) {
		return readiness.FilesystemObservation{}, nil
	}, func() (uint64, error) { return 0, nil })
	if !writes["a"].TryAcquire() {
		t.Fatal("write refused with a free slot")
	}
	defer writes["a"].Release()
	for _, id := range []string{"a", "b"} {
		for range 2 {
			if !searches[id].TryAcquire() {
				t.Fatalf("search in %s refused with a free slot", id)
			}
			defer searches[id].Release()
		}
	}
	if searches["a"].TryAcquire() {
		searches["a"].Release()
		t.Fatal("search exceeded the configured cap")
	}
	snapshot, err := provider(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a, b := snapshot.ProjectLimits["a"], snapshot.ProjectLimits["b"]
	if a.Writes.Limit == nil || *a.Writes.Limit != 1 || !a.Writes.AtLimit || a.Writes.InFlight != 1 || a.Writes.Refused != 0 ||
		a.Searches.Limit == nil || *a.Searches.Limit != 2 || !a.Searches.AtLimit || a.Searches.InFlight != 2 || a.Searches.Refused != 1 ||
		b.Writes != (httpapi.ProjectAdmissionStatus{}) || b.Searches != (httpapi.ProjectAdmissionStatus{InFlight: 2}) {
		t.Fatalf("admission snapshots = %+v", snapshot.ProjectLimits)
	}
}

func TestInstallationStatusDiskFullAndRestart(t *testing.T) {
	mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
	if mount == "" {
		t.Skip("requires a dedicated tmpfs via SLIPWAY_PARAM_ENOSPC_MOUNT")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	const tmpfsMagic = 0x01021994
	if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (256<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
		t.Fatalf("want an empty dedicated tmpfs of at most 256 MiB: %+v", fs)
	}
	binary := buildVolumeTestBinary(t)
	dir, filler := eventTestDiskPaths(t, mount)
	cfg := writeProjectFixture(t, `{"projects":["a","b"],"accounts":{
		"ops":{"password":"ops","monitor":true,"grants":{"a":["send","search"],"b":["send","search"]}}
	}}`, 0600)
	addr, client := startupTestAddress(t)
	client.http.Timeout = 2 * time.Second
	start := func() *child {
		t.Helper()
		p := startChild(t, binary, dir, addr.String(), "", "-project-config", cfg)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, addr.Port)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("SIGTERM: %v: %s", err, p.logs.String())
		}
	}
	request := func(method, path, payload string, code int) (http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth("ops", "ops")
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		body := serviceResponse(t, resp)
		if resp.StatusCode != code {
			t.Fatalf("%s %s = %d %q, want %d", method, path, resp.StatusCode, body, code)
		}
		return resp.Header, body
	}
	removeFiller := func() {
		t.Helper()
		if err := os.Remove(filler); err != nil {
			t.Fatal(err)
		}
	}
	checkStatus := func(writes httpapi.WriteStatus, events httpapi.EventSearchStatus, writeText, eventText string) {
		t.Helper()
		headers, body := request(http.MethodGet, "/statusz", "", http.StatusOK)
		requireInstallationStatus(t, headers, body, writes, events)
		headers, body = request(http.MethodGet, "/", "", http.StatusOK)
		requireInstallationPage(t, headers, body, writeText, eventText)
	}
	walkRaw := func(id string, want []store.Row) {
		t.Helper()
		_, body := request(http.MethodGet, "/projects/"+id+"/query?"+volumeBounds, "", http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(body), want)
	}
	const eventsA = "/projects/a/events?" + volumeBounds + "&class_uid=4002"
	const eventsB = "/projects/b/events?" + volumeBounds + "&class_uid=4002"
	const diskFull = "Disk full. Free space to resume writes."

	var a, b, indexed []store.Row
	for i := 1; i <= 24; i++ {
		row := store.Row{TS: eventEpoch.Add(time.Duration(i) * time.Second), Line: fmt.Sprintf("worker INFO job=%d queue=q%d", i, i%4)}
		if i%2 == 0 {
			row = eventTestRow(i, fmt.Sprintf("/items/%d", i))
			indexed = append(indexed, row)
		}
		a = append(a, row)
		b = append(b, store.Row{TS: row.TS, Line: fmt.Sprintf("kernel: eth0 link up seq=%d", i)})
	}
	p := start()
	request(http.MethodPost, "/projects/a/ingest", paddedProjectStatusRows(t, 192, a...), http.StatusNoContent)
	request(http.MethodPost, "/projects/b/ingest", paddedProjectStatusRows(t, 192, b...), http.StatusNoContent)
	checkStatus(httpapi.WriteReady, httpapi.EventSearchReady, "Ready", "Ready")

	fillEventTestDisk(t, filler)
	refused := store.Row{TS: eventEpoch.Add(25 * time.Second), Line: "worker INFO refused"}
	_, body := request(http.MethodPost, "/projects/a/ingest", paddedProjectStatusRows(t, 128, refused), http.StatusServiceUnavailable)
	if string(body) != "disk full\n" {
		t.Fatalf("full-disk ingest = %q", body)
	}
	checkStatus(httpapi.WriteDiskFull, httpapi.EventSearchReady, diskFull, "Ready")
	walkRaw("a", a)
	walkRaw("b", b)

	removeFiller()
	accepted := store.Row{TS: eventEpoch.Add(26 * time.Second), Line: "worker INFO accepted after recovery"}
	request(http.MethodPost, "/projects/a/ingest", paddedProjectStatusRows(t, 128, accepted), http.StatusNoContent)
	a = append(a, accepted)
	checkStatus(httpapi.WriteReady, httpapi.EventSearchReady, "Ready", "Ready")
	walkRaw("a", a)
	stop(p)

	fillEventTestDisk(t, filler)
	p = start()
	checkStatus(httpapi.WriteDiskFull, httpapi.EventSearchPartial, diskFull, "Available in some projects")
	walkRaw("a", a)
	walkRaw("b", b)
	_, body = request(http.MethodGet, eventsA, "", http.StatusServiceUnavailable)
	if string(body) != "event index unavailable\n" {
		t.Fatalf("project a events during recovery = %q", body)
	}
	_, body = request(http.MethodGet, eventsB, "", http.StatusOK)
	requireEventRows(t, bytes.NewReader(body))

	removeFiller()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		_, body := request(http.MethodGet, "/statusz", "", http.StatusOK)
		var snapshot httpapi.InstallationStatus
		if err := json.Unmarshal(body, &snapshot); err != nil {
			t.Fatalf("decode recovery status: %v", err)
		}
		if snapshot.WriteStatus == httpapi.WriteReady && snapshot.EventSearchStatus == httpapi.EventSearchReady {
			break
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("installation did not recover: %s", body)
		}
	}
	checkStatus(httpapi.WriteReady, httpapi.EventSearchReady, "Ready", "Ready")
	_, body = request(http.MethodGet, eventsA, "", http.StatusOK)
	requireEventRows(t, bytes.NewReader(body), indexed...)
	_, body = request(http.MethodGet, eventsB, "", http.StatusOK)
	requireEventRows(t, bytes.NewReader(body))
	stop(p)
}

func paddedProjectStatusRows(t *testing.T, width int, rows ...store.Row) string {
	t.Helper()
	var batch strings.Builder
	for _, row := range rows {
		payload, err := json.Marshal(row)
		if err != nil || len(payload) >= width {
			t.Fatalf("encode fixture row at width %d: %s (%v)", width, payload, err)
		}
		batch.Write(payload)
		batch.WriteString(strings.Repeat(" ", width-1-len(payload)))
		batch.WriteByte('\n')
	}
	return batch.String()
}

func requireInstallationStatus(t *testing.T, headers http.Header, body []byte, writes httpapi.WriteStatus, events httpapi.EventSearchStatus) {
	t.Helper()
	var snapshot httpapi.InstallationStatus
	if err := json.Unmarshal(body, &snapshot); err != nil {
		t.Fatalf("decode installation status: %v: %s", err, body)
	}
	if headers.Get("Cache-Control") != "no-store" || snapshot.WriteStatus != writes || snapshot.EventSearchStatus != events ||
		snapshot.RawSearchStatus != httpapi.RawSearchReady || snapshot.ResidentMemoryBudgetBytes != 268435456 ||
		snapshot.ResidentMemoryBytes == nil || *snapshot.ResidentMemoryBytes == 0 ||
		*snapshot.ResidentMemoryBytes > snapshot.ResidentMemoryBudgetBytes || snapshot.FilesystemAvailableBytes == nil ||
		(*snapshot.FilesystemAvailableBytes == 0) != (writes == httpapi.WriteDiskFull) {
		t.Fatalf("installation status = %s %v, want writes=%s events=%s and valid measurements", body, headers, writes, events)
	}
}

func requireInstallationPage(t *testing.T, headers http.Header, body []byte, writes, events string) {
	t.Helper()
	if headers.Get("Cache-Control") != "no-store" || !bytes.Contains(body, []byte("Installation status")) {
		t.Fatalf("installation home = %v %s", headers, body)
	}
	for _, field := range []struct{ id, want string }{
		{"write-status", writes}, {"event-search-status", events}, {"raw-search-status", "Ready"},
	} {
		if got := browserStatusField(t, body, field.id); got != field.want {
			t.Errorf("%s = %q, want %q", field.id, got, field.want)
		}
	}
	budget := browserStatusBytes(t, body, "resident-memory-budget-bytes")
	rss := browserStatusBytes(t, body, "resident-memory-bytes")
	free := browserStatusBytes(t, body, "filesystem-available-bytes")
	if budget != 268435456 || rss == 0 || rss > budget || (free == 0) != strings.HasPrefix(writes, "Disk full") {
		t.Fatalf("installation home measurements = %d free, %d resident, %d budget", free, rss, budget)
	}
}
