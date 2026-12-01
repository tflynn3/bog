//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

func TestProjectFollowNativeJournals(t *testing.T) {
	writer, err := exec.LookPath("systemd-journal-remote")
	if err != nil {
		for _, dir := range []string{"/usr/lib/systemd", "/lib/systemd"} {
			writer, err = exec.LookPath(filepath.Join(dir, "systemd-journal-remote"))
			if err == nil {
				break
			}
		}
		if err != nil {
			t.Skip("requires systemd-journal-remote")
		}
	}
	for _, program := range []string{"journalctl", "unshare", "mount"} {
		if _, err := exec.LookPath(program); err != nil {
			t.Skipf("requires %s", program)
		}
	}
	for _, path := range []string{"/var/log/journal", "/run/log/journal"} {
		if info, err := os.Stat(path); err != nil || !info.IsDir() {
			t.Skipf("requires %s as an isolated bind mount target", path)
		}
	}
	machineID, err := os.ReadFile("/etc/machine-id")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	persistent := filepath.Join(root, "persistent", strings.TrimSpace(string(machineID)))
	for _, dir := range []string{persistent, filepath.Join(root, "runtime"), filepath.Join(root, "persistent", "remote")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}

	// Give the real Bog subprocess private default journal directories while
	// systemd-journal-remote appends to the same files outside the namespace.
	wrapper := filepath.Join(root, "isolated-bog")
	const script = `#!/bin/sh
exec unshare --user --map-root-user --mount --propagation private sh -ec '
	mount --bind "$BOG_TEST_JOURNAL_ROOT/persistent" /var/log/journal
	mount --bind "$BOG_TEST_JOURNAL_ROOT/runtime" /run/log/journal
	exec "$BOG_TEST_JOURNAL_BOG" "$@"
' sh "$@"
`
	if err := os.WriteFile(wrapper, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BOG_TEST_JOURNAL_ROOT", root)
	t.Setenv("BOG_TEST_JOURNAL_BOG", "/bin/true")
	probeCtx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(probeCtx, wrapper).CombinedOutput(); err != nil {
		t.Skipf("isolating default journal locations requires mount namespaces: %v\n%s", err, out)
	}
	t.Setenv("BOG_TEST_JOURNAL_BOG", buildVolumeTestBinary(t))

	local := filepath.Join(persistent, "system.journal")
	explicit := filepath.Join(root, "explicit.journal")
	add := func(path, boot, message string, second int64) store.Row {
		t.Helper()
		ts := time.Unix(1767312000+second, 123456000).UTC()
		record := fmt.Sprintf("__REALTIME_TIMESTAMP=%d\n__MONOTONIC_TIMESTAMP=%d\n_BOOT_ID=%s\nMESSAGE=%s\n\n",
			ts.UnixMicro(), second*1000000, boot, message)
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, writer, "--split-mode=none", "--output="+path, "-")
		cmd.Stdin = strings.NewReader(record)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("write native journal %s: %v\n%s", path, err, out)
		}
		return store.Row{TS: ts, Line: message}
	}
	const boot = "03db3b3120bb4f6e8e9fcb5018897495"
	localRows := []store.Row{add(local, boot, "default journal first  ", 1)}
	explicitRows := []store.Row{add(explicit, boot, "explicit journal first", 1)}
	add(filepath.Join(root, "persistent", "remote", "remote-host.journal"), boot, "unassigned remote journal", 1)

	opts := fmt.Sprintf(`{"a":{"follow_journal":true,"write_concurrency":1},"b":{"follow_journals":[%q],"write_concurrency":1}}`, explicit)
	config := strings.Replace(validProjectFixture, `"projects":`, `"project_options":`+opts+`,"projects":`, 1)
	configPath := writeProjectFixture(t, config, 0600)
	data := privateDataDir(t)
	address, client := startupTestAddress(t)
	start := func() *child {
		p := startChild(t, wrapper, data, address.String(), "", "-project-config", configPath)
		t.Cleanup(func() {
			if !p.reaped {
				p.stop(t)
			}
		})
		return p
	}
	check := func(p *child, project string, rows []store.Row) {
		t.Helper()
		want := volumePayload(t, rows...)
		path := "/projects/" + project + "/query?" + volumeBounds + "&limit=10"
		var last string
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(30 * time.Millisecond) {
			select {
			case err := <-p.done:
				p.reaped = true
				t.Fatalf("Bog exited: %v\n%s", err, p.logs.String())
			default:
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, client.base+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.SetBasicAuth("reader", "fixture-reader")
			resp, err := client.http.Do(req)
			if err != nil {
				last = err.Error()
				continue
			}
			body := string(serviceResponse(t, resp))
			if resp.StatusCode == http.StatusOK && body == want {
				return
			}
			last = fmt.Sprintf("HTTP %d %q", resp.StatusCode, body)
		}
		t.Fatalf("GET %s = %s, want %q", path, last, want)
	}

	writeStatus := func() httpapi.ProjectWriteStatus {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, client.base+"/statusz", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth("monitor", "fixture-monitor")
		resp, err := client.http.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body := serviceResponse(t, resp)
		var snapshot httpapi.InstallationStatus
		if err := json.Unmarshal(body, &snapshot); err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %s %s, err = %v", resp.Status, body, err)
		}
		return snapshot.ProjectLimits["a"].Writes
	}

	p := start()
	check(p, "a", localRows)
	check(p, "b", explicitRows)
	waitForProjectWriteCondition(t, 4*time.Second, "initial journal checkpoint", func() bool {
		return writeStatus().InFlight == 0
	})
	heldBatch := volumePayload(t, store.Row{TS: eventEpoch, Line: "disconnected writer"})
	held, reader := openProjectIngestSocket(t, address.String(), "/projects/a/ingest", "svc", "fixture-secret", len(heldBatch), true)
	requireProjectContinue(t, reader)
	newRows := []store.Row{add(local, boot, "default journal live second", 2), add(local, boot, "default journal live third", 3)}
	waitForProjectWriteCondition(t, 4*time.Second, "default journal refusal", func() bool {
		writes := writeStatus()
		return writes.AtLimit && writes.InFlight == 1 && writes.Refused > 0
	})
	check(p, "a", localRows)
	closeProjectIngestSocket(t, held)
	localRows = append(localRows, newRows...)
	check(p, "a", localRows)
	check(p, "b", explicitRows)
	p.stop(t)

	localRows = append(localRows, add(local, boot, "default journal after stop", 4))
	explicitRows = append(explicitRows, add(explicit, boot, "explicit journal after stop", 2))
	p = start()
	check(p, "a", localRows)
	check(p, "b", explicitRows)
	p.stop(t)
}
