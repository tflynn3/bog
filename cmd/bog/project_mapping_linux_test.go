package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
)

const runtimeMappingRule = `{"mappings":[{"class_uid":3002,"pattern":"^LOGIN (?P<u>[^ ]+) ","fields":{"user.name":"${u}","status_id":%d}}]}`

func runtimeMappingCandidate(t *testing.T, status int) httpapi.MappingCandidate {
	t.Helper()
	data := fmt.Appendf(nil, runtimeMappingRule, status)
	projector, err := ingest.CompileEventMappings(data)
	requireCheckpointOK(t, err)
	return httpapi.MappingCandidate{JSON: data, Projector: projector}
}

func waitForRuntimeMapping(t *testing.T, status func() httpapi.MappingBuildState, want httpapi.MappingBuildState) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		got := status()
		if got == want {
			return
		}
		if got != httpapi.MappingBuilding {
			t.Fatalf("mapping status %s, want %s", got, want)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("mapping stayed in %s, want %s", got, want)
		case <-tick.C:
		}
	}
}

func TestProjectMappingPinnedReadersAndBackupCut(t *testing.T) {
	ctx := t.Context()
	cfg, err := parseProjectConfig([]byte(`{"projects":["a","b"],` + recoveryAccounts + `}`))
	requireCheckpointOK(t, err)
	s, err := openProjectStorage(ctx, privateDataDir(t), cfg.ids)
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, boundedShutdown(s.close)) })

	project := s.projects[0]
	controller := project.mapping
	state := func() httpapi.MappingBuildState {
		status, err := controller.MappingStatus(ctx)
		requireCheckpointOK(t, err)
		return status.State
	}
	appendRow := func(tag string) store.Row {
		t.Helper()
		row := store.Row{TS: recoveryStart, Line: "LOGIN ana " + tag}
		requireCheckpointOK(t, project.AppendContext(ctx, encodeCheckpointBatch(t, []store.Row{row}), []store.Row{row}))
		return row
	}
	retained := appendRow("checkpoint")
	requireCheckpointOK(t, project.active.compact(ctx, compactionJob{cutoff: 1}))
	tail := appendRow("tail")
	oldRules := runtimeMappingCandidate(t, 1)
	requireCheckpointOK(t, controller.StartMappingBuild(ctx, oldRules))
	waitForRuntimeMapping(t, state, httpapi.MappingReady)

	req := httpapi.EventRequest{
		Start: recoveryStart, End: recoveryStart.Add(time.Second), Limit: 10, ScanBytes: aggregateScanBytes,
		Filter: ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: ingest.Authentication, User: "ana", Status: 1}},
	}
	openEvents := func() httpapi.EventCapture {
		t.Helper()
		capture, err := project.active.OpenEvents(ctx, req, store.NewQueryWork(ctx, 1<<20))
		requireCheckpointOK(t, err)
		t.Cleanup(func() { requireCheckpointOK(t, capture.Close()) })
		return capture
	}
	assertRows := func(capture httpapi.EventCapture, want ...store.Row) {
		t.Helper()
		var got []store.Row
		err := capture.Scan(ctx, req, store.NewQueryWork(ctx, 1<<20), func(row httpapi.EventRow) error {
			got = append(got, row.Raw)
			return nil
		})
		requireCheckpointOK(t, err)
		if !slices.Equal(got, want) {
			t.Fatalf("status %d event rows = %v, want %v", req.Filter.Status, got, want)
		}
	}
	oldReader := openEvents()
	newRules := runtimeMappingCandidate(t, 2)

	// Stop the worker at the maintenance gate, then cancel the request that
	// submitted it. A second request cannot replace the accepted candidate.
	project.active.maintenance.Lock()
	gateHeld := true
	defer func() {
		if gateHeld {
			project.active.maintenance.Unlock()
		}
	}()
	request, cancel := context.WithCancel(ctx)
	err = controller.StartMappingBuild(request, newRules)
	cancel()
	requireCheckpointOK(t, err)
	if got := state(); got != httpapi.MappingBuilding {
		t.Fatalf("accepted build status = %s", got)
	}
	for _, p := range s.projects {
		if err := p.mapping.StartMappingBuild(ctx, oldRules); !errors.Is(err, httpapi.ErrMappingBuildBusy) {
			t.Fatalf("concurrent mapping admission: %v", err)
		}
	}
	live := appendRow("during build")
	page, err := project.active.Page(ctx, httpapi.PageRequest{
		Filter: httpapi.PageFilter{Start: recoveryStart, End: recoveryStart.Add(time.Second)}, Limit: 10,
	}, store.NewQueryWork(ctx, 1<<20))
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, project.active.Release(page.Capture))
	if len(page.Rows) != 3 || page.Rows[2].Row != live {
		t.Fatalf("raw page during build: %+v", page)
	}

	parent := privateDataDir(t)
	unlock := lockBackupTestPublisher(t, parent)
	defer unlock()
	service := newBackupHandler(ctx, parent, s.backupExporter(cfg, nil))
	done := startBackupTestRequest(t, ctx, service, `{"name":"before"}`)
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for project.active.budget.Usage().InUse[checkpoint.LiveCaptures] != 3 {
		select {
		case <-tick.C:
		case <-timer.C:
			t.Fatal("backup did not pin both projects")
		}
	}
	project.active.maintenance.Unlock()
	gateHeld = false
	waitForRuntimeMapping(t, state, httpapi.MappingReady)
	unlock()
	if out := awaitBackupResponse(t, done); out.Code != http.StatusCreated {
		t.Fatalf("overlapping backup: %d %s", out.Code, out.Body)
	}
	after := appendRow("after publication")
	for _, tc := range []struct {
		name string
		rule httpapi.MappingCandidate
		rows uint64
	}{{"before", oldRules, 3}, {"after", newRules, 4}} {
		path := filepath.Join(parent, tc.name)
		if tc.name == "after" {
			_, err := s.backupExporter(cfg, nil)(ctx, path)
			requireCheckpointOK(t, err)
		}
		bundle, err := backup.OpenShared(path)
		requireCheckpointOK(t, err)
		if bundle == nil {
			t.Fatalf("%s backup lacks a shared manifest", tc.name)
		}
		settings, receipt := bundle.Settings(), bundle.Receipt()
		_, err = validateSharedSettings(bundle)
		requireCheckpointOK(t, errors.Join(err, bundle.Close()))
		if !slices.Equal(settings.Mappings["a"], tc.rule.JSON) || len(settings.Mappings) != 1 || receipt.Rows != tc.rows {
			t.Fatalf("%s backup settings or receipt differ: %+v", tc.name, receipt)
		}
	}
	assertRows(oldReader, retained, tail)
	requireCheckpointOK(t, oldReader.Close())

	// The next checkpoint must publish sidecars for the newly selected
	// projector. The same event reader also survives that replacement.
	req.Filter.Status = 2
	cutoverReader := openEvents()
	assertRows(cutoverReader, retained, tail, live, after)
	requireCheckpointOK(t, project.active.compact(ctx, compactionJob{cutoff: 4}))
	assertRows(cutoverReader, retained, tail, live, after)
	assertRows(openEvents(), retained, tail, live, after)

	// A deterministic staging refusal leaves the selected projector and
	// both event indexes available.
	requireCheckpointOK(t, stageMappingSelection(s.primary.root, "a", oldRules.JSON))
	requireCheckpointOK(t, controller.StartMappingBuild(ctx, oldRules))
	waitForRuntimeMapping(t, state, httpapi.MappingFailed)
	assertRows(openEvents(), retained, tail, live, after)
}

func TestProjectMappingLivePairedRestartAndRestore(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	primary, additional, backups := privateDataDir(t), privateDataDir(t), privateDataDir(t)
	config := writeProjectFixture(t, `{"projects":["a","b"],"accounts":{
		"op":{"password":"private-op","backup":true,"grants":{"a":["search","manage_mappings","send"],"b":["search","send"]}},
		"reader":{"password":"private-reader","grants":{"a":["search"]}}
	}}`, 0600)
	server, client := startRecoveryServer(t, binary, primary, "", config, backups)
	rows := []store.Row{
		{TS: recoveryStart, Line: "LOGIN ana  original  %2F"},
		{TS: recoveryStart, Line: "LOGIN ana\t unmatched"},
		{TS: recoveryStart, Line: "LOGIN ana writable <&>"},
		{TS: recoveryStart, Line: "LOGIN ana after restart"},
	}
	appendRows := func(id string, rows ...store.Row) {
		t.Helper()
		requireRecoveryResponse(t, client, "POST", "/projects/"+id+"/ingest", "op", volumePayload(t, rows...), 204)
	}
	const mappingPath = "/projects/a/ocsf-mappings"
	apply := func(candidate httpapi.MappingCandidate) {
		t.Helper()
		requireRecoveryResponse(t, client, "PUT", mappingPath, "op", string(candidate.JSON), 202)
		waitForRuntimeMapping(t, func() httpapi.MappingBuildState {
			out := requireRecoveryResponse(t, client, "GET", mappingPath+"/status", "op", "", 200)
			var status httpapi.MappingStatus
			requireCheckpointOK(t, json.Unmarshal([]byte(out.body), &status))
			return status.State
		}, httpapi.MappingReady)
	}
	assertEvents := func(status int, rows ...store.Row) {
		t.Helper()
		path := fmt.Sprintf("/events?%s&class_uid=3002&user.name=ana&status_id=%d", recoveryBounds, status)
		var want []wantLocalEvent
		for _, row := range rows {
			want = append(want, wantLocalEvent{row, fmt.Sprintf(`{"class_uid":3002,"user":{"name":"ana"},"status_id":%d}`, status)})
		}
		out := requireRecoveryResponse(t, client, "GET", "/projects/a"+path, "op", "", 200)
		requireLocalEvents(t, []byte(out.body), want)
		out = requireRecoveryResponse(t, client, "GET", "/projects/b"+path, "op", "", 200)
		requireLocalEvents(t, []byte(out.body), nil)
	}
	appendRows("a", rows[0])
	appendRows("a", rows[1])
	initial := runtimeMappingCandidate(t, 1)
	apply(initial)
	stopRecoveryServer(t, server)
	s, err := openProjectStorage(t.Context(), primary, []string{"a", "b"})
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, errors.Join(s.projects[0].active.compact(t.Context(), compactionJob{cutoff: 1}), boundedShutdown(s.close)))

	server, client = startRecoveryServer(t, binary, primary, additional, config, backups)
	appendRows("a", rows[2])
	appendRows("b", rows[2])
	assertEvents(1, rows[0], rows[2])
	rules := runtimeMappingCandidate(t, 2)
	requireRecoveryResponse(t, client, "PUT", mappingPath, "reader", string(rules.JSON), 403)
	requireRecoveryResponse(t, client, "PUT", "/projects/b/ocsf-mappings", "op", string(rules.JSON), 403)
	requireRecoveryResponse(t, client, "PUT", mappingPath, "op", `{"mappings":[{}]}`, 400)
	apply(rules)
	assertEvents(2, rows[0], rows[2])
	err = server.signalAndWait(t, syscall.SIGKILL, 4*time.Second)
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("expected child termination by SIGKILL, got %v", err)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
		t.Fatalf("expected child termination by SIGKILL, got %v", exit)
	}

	// Startup ignores a left-behind stage even when its payload is valid.
	root, err := os.OpenRoot(additional)
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, errors.Join(stageMappingSelection(root, "a", initial.JSON), root.Close()))
	server, client = startRecoveryServer(t, binary, primary, additional, config, backups)
	appendRows("a", rows[3])
	assertEvents(2, rows[0], rows[2], rows[3])
	out := requireRecoveryResponse(t, client, http.MethodPost, "/backups", "op", `{"name":"applied"}`, 201)
	receipt := decodeRecoveryReceipt(t, []byte(out.body))
	if receipt.Rows != 5 {
		t.Fatalf("backup captured %d rows, want 5", receipt.Rows)
	}
	stopRecoveryServer(t, server)
	bundle := filepath.Join(backups, "applied")
	dest, extra := privateDataDir(t), privateDataDir(t)
	runRecoveryCLI(t, binary, []string{"verify-backup", "-backup", bundle}, receipt)
	runRecoveryCLI(t, binary, []string{"restore-backup", "-backup", bundle, "-dest", dest, "-additional-data-dir", extra}, receipt)
	server, client = startRecoveryServer(t, binary, dest, extra, filepath.Join(dest, restoredConfig), "")
	t.Cleanup(func() { stopRecoveryServer(t, server) })
	assertEvents(2, rows[0], rows[2], rows[3])
	out = requireRecoveryResponse(t, client, "GET", "/projects/a/query?"+recoveryBounds, "op", "", 200)
	if out.body != volumePayload(t, rows...) {
		t.Fatalf("restored raw rows differ: %s", out.body)
	}
}

func TestProjectMappingShutdownCancelsAndJoinsBuild(t *testing.T) {
	dir := privateDataDir(t)
	s, err := openProjectStorage(t.Context(), dir, []string{"a"})
	requireCheckpointOK(t, err)
	project := s.projects[0]
	controller := project.mapping
	candidate := runtimeMappingCandidate(t, 1)
	project.active.maintenance.Lock()
	err = controller.StartMappingBuild(t.Context(), candidate)
	s.mappingBuilds.stop()
	project.active.maintenance.Unlock()
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, boundedShutdown(s.close))

	status, err := controller.MappingStatus(t.Context())
	requireCheckpointOK(t, err)
	if status.State != httpapi.MappingFailed {
		t.Fatalf("canceled build status = %s", status.State)
	}
	if err := controller.StartMappingBuild(t.Context(), candidate); !errors.Is(err, httpapi.ErrMappingUnavailable) {
		t.Fatalf("build admission after shutdown: %v", err)
	}
	for _, name := range []string{projectMappingName("a"), projectMappingStage("a")} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("canceled build left %s: %v", name, err)
		}
	}
}
