//go:build linux

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/store"
)

const (
	recoveryAccounts = `"accounts":{
		"op":{"password":"private-op","backup":true,"grants":{}},
		"sender":{"password":"private-sender","grants":{"a":["send"],"b":["send"]}},
		"ana":{"password":"private-ana","grants":{"a":["search","export"],"b":["search"]}}
	}`
	recoveryBounds = "start=2026-01-01T00:00:00Z&end=2026-01-01T00:01:00Z"
)

var recoveryStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func startRecoveryServer(t *testing.T, binary, dir, extra, config, backups string) (*child, serviceClient) {
	t.Helper()
	address, client := startupTestAddress(t)
	client.http.Timeout = 3 * time.Second
	t.Cleanup(client.http.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	p := startChildWithReapTimeout(t, 2*time.Second, binary, dir, address.String(), "", "-project-config", config, "-additional-data-dir", extra, "-backup-dir", backups)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("shared listener for %s: %s", dir, p.logs.String())
		}
	})
	waitForCrashTestHealth(t, ctx, client, p, address.Port)
	return p, client
}

func stopRecoveryServer(t *testing.T, p *child) {
	t.Helper()
	if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
		t.Fatalf("stop shared listener: %v: %s", err, p.logs.String())
	}
}

func recoveryRequest(ctx context.Context, client serviceClient, method, path, account, data string) (result recoveryResponse, err error) {
	req, err := http.NewRequestWithContext(ctx, method, client.base+path, strings.NewReader(data))
	if err != nil {
		return result, err
	}
	if account == "wrong" {
		req.SetBasicAuth("op", "wrong")
	} else if account != "" {
		req.SetBasicAuth(account, "private-"+account)
	}
	transport := client.http
	if method == http.MethodPost && path == "/backups" {
		transport = &http.Client{Transport: client.http.Transport, Timeout: 25 * time.Second}
	}
	resp, err := transport.Do(req)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	content, err := io.ReadAll(resp.Body)
	return recoveryResponse{resp.StatusCode, resp.Header, string(content)}, err
}

type recoveryResponse struct {
	status int
	header http.Header
	body   string
}

func requireRecoveryResponse(t *testing.T, client serviceClient, method, path, account, data string, want int) recoveryResponse {
	t.Helper()
	res, err := recoveryRequest(t.Context(), client, method, path, account, data)
	if err != nil || res.status != want {
		t.Fatalf("%s %s as %q: got %d %q, error %v, want %d", method, path, account, res.status, res.body, err, want)
	}
	return res
}

func runRecoveryCLI(t *testing.T, binary string, args []string, want backup.Receipt) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	// Exercise private publication even when the inherited umask removes
	// all permissions from new files and directories.
	command := append([]string{"-c", `umask 0777; exec "$@"`, "bog-recovery", binary}, args...)
	cmd := exec.CommandContext(ctx, "sh", command...)
	cmd.WaitDelay = 2 * time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v: %s", args[0], err, stderr.String())
	}
	if receipt := decodeRecoveryReceipt(t, out); receipt != want {
		t.Fatalf("%s receipt = %+v, want %+v", args[0], receipt, want)
	}
}

func decodeRecoveryReceipt(t *testing.T, data []byte) backup.Receipt {
	t.Helper()
	var result backup.Receipt
	if err := json.Unmarshal(data, &result); err != nil || !backupDigestPattern.MatchString(result.RecoveryPoint) {
		t.Fatalf("bad recovery receipt %q: %v", data, err)
	}
	return result
}

func TestSharedBackupPermissionAndRestoredSettings(t *testing.T) {
	bin := buildVolumeTestBinary(t)
	p, backups := privateDataDir(t), privateDataDir(t)
	d := filepath.Join(t.TempDir(), "restore")
	mapping := ` { "mappings":[{"class_uid":3002,"pattern":"^LOGIN (?P<u>[^ ]+)$","fields":{"user.name":"${u}","status_id":1}}] } ` + "\n"
	rules := writeProjectFixture(t, mapping, 0600)
	cfg := writeProjectFixture(t, fmt.Sprintf(`{"projects":["b","a"],%s,"project_options":{"a":{"ocsf_mappings":%q,"write_concurrency":2,"search_concurrency":2}}}`, recoveryAccounts, rules), 0600)
	server, client := startRecoveryServer(t, bin, p, "", cfg, backups)
	first := store.Row{TS: recoveryStart, Line: "LOGIN ana"}
	for _, id := range []string{"a", "b"} {
		requireRecoveryResponse(t, client, "POST", "/projects/"+id+"/ingest", "sender", volumePayload(t, first), 204)
	}
	for _, tc := range []struct {
		method, account, body string
		status                int
	}{
		{"POST", "", `{"name":"s"}`, 401},
		{"POST", "wrong", `{"name":"s"}`, 401},
		{"POST", "ana", `{"name":"s"}`, 403},
		{"GET", "", "", 401},
		{"GET", "ana", "", 403},
		{"GET", "op", "", 405},
		{"POST", "op", `{"name":"../escape"}`, 400},
		{"POST", "op", strings.Repeat(" ", maxBackupRequestBytes+1), 413},
	} {
		res := requireRecoveryResponse(t, client, tc.method, "/backups", tc.account, tc.body, tc.status)
		if tc.status == 401 && res.header.Get("WWW-Authenticate") == "" || tc.status == 405 && res.header.Get("Allow") != "POST" {
			t.Fatalf("wrong backup response headers: %v", res.header)
		}
	}
	// A path replacement after startup must never change the backed up rules.
	if err := os.WriteFile(rules, []byte("bad replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	res := requireRecoveryResponse(t, client, "POST", "/backups", "op", `{"name":"s"}`, 201)
	want := decodeRecoveryReceipt(t, []byte(res.body))
	if want.Rows != 2 {
		t.Fatalf("backup rows = %d", want.Rows)
	}
	stopRecoveryServer(t, server)
	if err := errors.Join(os.Remove(cfg), os.Remove(rules)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(backups, "s")
	runRecoveryCLI(t, bin, []string{"verify-backup", "-backup", path}, want)
	runRecoveryCLI(t, bin, []string{"restore-backup", "-backup", path, "-dest", d}, want)
	rules = filepath.Join(d, restoredMappings, "a.json")
	cfg = filepath.Join(d, restoredConfig)
	for _, path := range []string{rules, cfg} {
		info, err := os.Stat(path)
		if err != nil || info.Mode() != 0600 {
			t.Fatalf("restored settings must be private: %v %v", info, err)
		}
	}
	if data, err := os.ReadFile(rules); err != nil || string(data) != mapping {
		t.Fatalf("mapping bytes differ: %q %v", data, err)
	}
	restored, err := loadProjectConfig(cfg)
	if err != nil || restored.options["a"].WriteConcurrency != 2 || restored.options["a"].SearchConcurrency != 2 {
		t.Fatalf("restored options differ: %v", err)
	}

	server, client = startRecoveryServer(t, bin, d, "", cfg, "")
	events := func(id string, want ...store.Row) {
		t.Helper()
		res := requireRecoveryResponse(t, client, "GET", "/projects/"+id+"/events?"+recoveryBounds+"&class_uid=3002&user.name=ana", "ana", "", 200)
		var expected []wantLocalEvent
		for _, row := range want {
			expected = append(expected, wantLocalEvent{row, `{"class_uid":3002,"user":{"name":"ana"},"status_id":1}`})
		}
		requireLocalEvents(t, []byte(res.body), expected)
	}
	events("a", first)
	events("b")
	for _, tc := range []struct {
		path, account string
		status        int
	}{
		{"/projects/a/export", "ana", 200},
		{"/projects/b/query", "ana", 200},
		{"/projects/b/export", "ana", 403},
		{"/projects/a/query", "sender", 403},
		{"/projects/a/query", "op", 403},
		{"/projects/a/query", "wrong", 401},
	} {
		res := requireRecoveryResponse(t, client, "GET", tc.path+"?"+recoveryBounds, tc.account, "", tc.status)
		if tc.status == 200 && res.body != volumePayload(t, first) {
			t.Fatalf("unexpected restored row: %s", res.body)
		}
	}
	second := store.Row{TS: recoveryStart.Add(time.Second), Line: first.Line}
	requireRecoveryResponse(t, client, "POST", "/projects/a/ingest", "sender", volumePayload(t, second), 204)
	stopRecoveryServer(t, server)
	server, client = startRecoveryServer(t, bin, d, "", cfg, "")
	events("a", first, second)
	stopRecoveryServer(t, server)
}

func TestPairedProjectBackupCommittedCut(t *testing.T) {
	bin := buildVolumeTestBinary(t)
	p, x, d, y, backups := privateDataDir(t), privateDataDir(t), privateDataDir(t), privateDataDir(t), privateDataDir(t)
	cfg := writeProjectFixture(t, `{"projects":["a","b"],`+recoveryAccounts+`}`, 0600)
	server, client := startRecoveryServer(t, bin, p, "", cfg, backups)
	want := make([][]store.Row, 2)
	const seedSize = 4096
	index := 0
	seed := func() {
		t.Helper()
		for j, id := range []string{"a", "b"} {
			for i := 0; i < seedSize; i += 512 {
				rows := make([]store.Row, 0, 512)
				for range 512 {
					rows = append(rows, recoverySeedRow(index))
					index++
				}
				data := volumePayload(t, rows...)
				if len(data) != 512*1024 {
					t.Fatalf("unexpected seed batch size %d", len(data))
				}
				requireRecoveryResponse(t, client, "POST", "/projects/"+id+"/ingest", "sender", data, 204)
				want[j] = append(want[j], rows...)
			}
		}
	}
	seed()
	stopRecoveryServer(t, server)
	server, client = startRecoveryServer(t, bin, p, x, cfg, backups)
	before := allocatedRecoveryBytes(t, x)
	seed()
	if grown := allocatedRecoveryBytes(t, x) - before; grown < 1<<20 {
		t.Fatalf("additional source directory grew by only %d bytes", grown)
	}

	live := make([][]store.Row, 64)
	payloads := make([]string, len(live))
	for i := range live {
		live[i] = []store.Row{recoverySeedRow(index + 2*i), recoverySeedRow(index + 2*i + 1)}
		payloads[i] = volumePayload(t, live[i]...)
	}
	type liveEvent struct {
		backup bool
		err    error
		result recoveryResponse
	}
	continueIntake := make(chan struct{})
	events := make(chan liveEvent, len(live)+1)
	ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
	intakeDone := make(chan struct{})
	var backupDone chan struct{}
	defer func() {
		cancel()
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		for _, done := range []chan struct{}{intakeDone, backupDone} {
			if done == nil {
				continue
			}
			select {
			case <-done:
			case <-deadline.C:
				t.Error("backup or intake worker failed to stop after cancellation")
				return
			}
		}
	}()
	go func() {
		defer close(intakeDone)
		for i, data := range payloads {
			id := []string{"a", "b"}[i%2]
			res, err := recoveryRequest(ctx, client, "POST", "/projects/"+id+"/ingest", "sender", data)
			if err != nil || res.status != 204 {
				events <- liveEvent{err: fmt.Errorf("append %d: %d %s %v", i, res.status, res.body, err)}
				return
			}
			events <- liveEvent{}
			if i == 0 {
				select {
				case <-continueIntake:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	select {
	case event := <-events:
		if event.err != nil {
			t.Fatal(event.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first live batch timed out")
	}
	backupDone = make(chan struct{})
	go func() {
		defer close(backupDone)
		res, err := recoveryRequest(ctx, client, "POST", "/backups", "op", `{"name":"s"}`)
		events <- liveEvent{backup: true, result: res, err: err}
	}()
	close(continueIntake)
	var receiptResponse recoveryResponse
	acked, atReceipt := 1, 0
	for range len(live) {
		select {
		case event := <-events:
			if event.err != nil {
				t.Fatal(event.err)
			}
			if event.backup {
				atReceipt = acked
				receiptResponse = event.result
			} else {
				acked++
			}
		case <-ctx.Done():
			t.Fatal("concurrent backup and intake timed out")
		}
	}
	if receiptResponse.status != 201 || atReceipt < 2 {
		t.Fatalf("backup = %v, %d batches acknowledged before receipt", receiptResponse, atReceipt)
	}
	receipt := decodeRecoveryReceipt(t, []byte(receiptResponse.body))
	if receipt.Rows < seedSize*4+2 || receipt.Rows > seedSize*4+2*uint64(len(live)) || receipt.Rows%2 != 0 {
		t.Fatalf("invalid committed cut: %+v", receipt)
	}
	for i, rows := range live[:(receipt.Rows-seedSize*4)/2] {
		want[i%2] = append(want[i%2], rows...)
	}
	requireRecoveryResponse(t, client, "POST", "/projects/a/ingest", "sender", volumePayload(t, recoverySeedRow(index+128), recoverySeedRow(index+129)), 204)
	stopRecoveryServer(t, server)

	path := filepath.Join(backups, "s")
	runRecoveryCLI(t, bin, []string{"verify-backup", "-backup", path}, receipt)
	before = allocatedRecoveryBytes(t, y)
	runRecoveryCLI(t, bin, []string{"restore-backup", "-backup", path, "-dest", d, "-additional-data-dir", y}, receipt)
	if grown := allocatedRecoveryBytes(t, y) - before; grown < 1<<20 {
		t.Fatalf("additional restore directory grew by only %d bytes", grown)
	}
	server, client = startRecoveryServer(t, bin, d, y, filepath.Join(d, restoredConfig), "")
	walkCtx, stopWalk := context.WithTimeout(t.Context(), 20*time.Second)
	defer stopWalk()
	for j, id := range []string{"a", "b"} {
		query := "/projects/" + id + "/query?" + recoveryBounds
		var rows []store.Row
		for next := query + "&page=1"; next != ""; {
			res, err := recoveryRequest(walkCtx, client, "GET", next, "ana", "")
			if err != nil || res.status != 200 {
				t.Fatalf("query %s after %d rows: %d %s %v", id, len(rows), res.status, res.body, err)
			}
			previous := len(rows)
			decoder := json.NewDecoder(strings.NewReader(res.body))
			for {
				var row store.Row
				if err := decoder.Decode(&row); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				rows = append(rows, row)
			}
			next = ""
			if cursor := res.header.Get("Bog-Next-Cursor"); cursor != "" {
				if len(rows) <= previous || len(rows) >= len(want[j]) {
					t.Fatalf("cursor after %d rows did not advance within the captured history for %s", len(rows), id)
				}
				next = query + "&cursor=" + url.QueryEscape(cursor)
			}
		}
		if !slices.Equal(rows, want[j]) {
			t.Fatalf("project %s: received %d rows, wanted %d exact timestamps and raw lines", id, len(rows), len(want[j]))
		}
	}
	stopRecoveryServer(t, server)
}

func recoverySeedRow(index int) store.Row {
	prefix := []string{
		fmt.Sprintf("api INFO deployed job=%d", index),
		fmt.Sprintf("192.0.2.%d GET /jobs/%d 200", 1+index%254, index),
		fmt.Sprintf("edge sshd[%d]: session opened", index),
	}[index%3]
	row := store.Row{TS: recoveryStart.Add(time.Duration(index) * time.Millisecond), Line: prefix + " req="}
	b, err := json.Marshal(row)
	if err != nil {
		panic(err) // The fixture has a fixed valid timestamp and JSON schema.
	}
	length := len(row.Line) + 1023 - len(b)
	for part := 0; len(row.Line) < length; part++ {
		digest := sha256.Sum256(fmt.Appendf(nil, "%d:%d", index, part))
		row.Line += hex.EncodeToString(digest[:])
	}
	row.Line = row.Line[:length]
	return row
}

func allocatedRecoveryBytes(t *testing.T, root string) int64 {
	t.Helper()
	var used int64
	err := filepath.WalkDir(root, func(path string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		var stat syscall.Stat_t
		if err := syscall.Lstat(path, &stat); err != nil {
			return err
		}
		used += stat.Blocks * 512
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return used
}

func TestPairedProjectBackupCancellationReleasesPins(t *testing.T) {
	cfg, err := parseProjectConfig([]byte(`{"projects":["a","b"],` + recoveryAccounts + `}`))
	if err != nil {
		t.Fatal(err)
	}
	s, err := openProjectVolumes(t.Context(), privateDataDir(t), privateDataDir(t), cfg.ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := boundedShutdown(s.close); err != nil {
			t.Error(err)
		}
	})
	parent := privateDataDir(t)
	lockBackupTestPublisher(t, parent)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := startBackupTestRequest(t, ctx, newBackupHandler(t.Context(), parent, s.backupExporter(cfg, nil)), `{"name":"s"}`)
	owner := s.projects[0].active
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for owner.budget.Usage().InUse[checkpoint.LiveCaptures] != 4 {
		select {
		case <-tick.C:
		case out := <-done:
			t.Fatalf("backup responded before capturing both members of each project: %d %s", out.Code, out.Body)
		case <-ctx.Done():
			t.Fatal("backup did not pin all four project members")
		}
	}
	cancel()
	if out := awaitBackupResponse(t, done); out.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled backup returned %d: %s", out.Code, out.Body)
	}
	assertBackupCaptures(t, owner, 0)
	if _, err := os.Lstat(filepath.Join(parent, "s")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled backup destination: %v", err)
	}
}

func TestSharedRestoreRetryAndMembershipFence(t *testing.T) {
	cfgPath := writeProjectFixture(t, `{"projects":["a","b"],`+recoveryAccounts+`}`, 0600)
	cfg, err := loadProjectConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	p, x, d, y := privateDataDir(t), privateDataDir(t), privateDataDir(t), privateDataDir(t)
	s, err := openProjectVolumes(t.Context(), p, x, cfg.ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(privateDataDir(t), "paired")
	receipt, err := s.backupExporter(cfg, nil)(t.Context(), path)
	if err := errors.Join(err, boundedShutdown(s.close)); err != nil {
		t.Fatal(err)
	}
	// A bad image encountered during copying must leave both destinations
	// fenced and neither project's history published.
	tail := filepath.Join(path, "image-0-a", "bog.wal.tail")
	validTail, err := os.ReadFile(tail)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tail, []byte("corrupt suffix"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := restoreBackupCommand(t.Context(), path, d, y); !errors.Is(err, backup.ErrIntegrity) {
		t.Fatalf("restore of damaged image: %v", err)
	}
	for _, dest := range []string{d, y} {
		if _, err := os.Readlink(filepath.Join(dest, sharedRestoreMarker)); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(filepath.Join(dest, projectDirectory)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("damaged image published in %q: %v", dest, err)
		}
	}
	if err := os.WriteFile(tail, validTail, 0600); err != nil {
		t.Fatal(err)
	}
	bundle, err := backup.OpenShared(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := bundle.Close(); err != nil {
			t.Error(err)
		}
	})
	cancelBeforeCommit := func() {
		t.Helper()
		file, err := validateSharedSettings(bundle)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err = restoreShared(ctx, bundle, file, path, d, y, func() error { cancel(); return nil })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected canceled restore, got %v", err)
		}
	}
	cancelBeforeCommit()
	configLink := filepath.Join(filepath.Dir(d), "linked-restored-settings")
	if err := os.Link(filepath.Join(d, restoredConfig), configLink); err != nil {
		t.Fatal(err)
	}
	if _, err := restoreBackupCommand(t.Context(), path, d, y); err == nil || !strings.Contains(err.Error(), "installed shared restore settings differ") {
		t.Fatalf("restore accepted linked settings: %v", err)
	}
	if err := os.Remove(configLink); err != nil {
		t.Fatal(err)
	}
	other := privateDataDir(t)
	if _, err := restoreBackupCommand(t.Context(), path, d, other); err == nil || !strings.Contains(err.Error(), "different pending shared restore") {
		t.Fatalf("retry with a different additional inode: %v", err)
	}
	if entries, err := os.ReadDir(other); err != nil || len(entries) != 0 {
		t.Fatalf("mismatched retry modified the replacement directory: %v %v", entries, err)
	}
	for _, pair := range [][2]string{{d, ""}, {d, y}, {y, ""}, {y, d}} {
		if s, err := openProjectVolumes(t.Context(), pair[0], pair[1], cfg.ids, nil); err == nil {
			t.Fatal(errors.Join(errors.New("interrupted restore allowed startup"), boundedShutdown(s.close)))
		}
	}
	// Exercise retry after the additional artifacts and the primary images
	// were installed, with some primary artifacts still staged.
	ready := filepath.Join(d, sharedRestoreReady)
	if err := os.Mkdir(ready, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{restoredConfig, volumeMembershipFile} {
		if err := os.Rename(filepath.Join(d, name), filepath.Join(ready, name)); err != nil {
			t.Fatal(err)
		}
	}
	cancelBeforeCommit()
	// Exercise retry after the additional marker has been removed.
	if err := os.Remove(filepath.Join(y, sharedRestoreMarker)); err != nil {
		t.Fatal(err)
	}
	got, err := restoreBackupCommand(t.Context(), path, d, y)
	if err != nil || got != receipt {
		t.Fatalf("retry restore: %+v %v", got, err)
	}
	if _, err := restoreBackupCommand(t.Context(), path, d, y); err == nil {
		t.Fatal("completed restore was overwritten")
	}
	unrelated := privateDataDir(t)
	sentinel := filepath.Join(unrelated, "unrelated")
	if err := os.WriteFile(sentinel, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	fresh := privateDataDir(t)
	if _, err := restoreBackupCommand(t.Context(), path, fresh, unrelated); err == nil {
		t.Fatal("restore attempted to replace unrelated data")
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "keep" {
		t.Fatalf("restore modified unrelated data: %q %v", b, err)
	}
	if entries, err := os.ReadDir(fresh); err != nil || len(entries) != 0 {
		t.Fatalf("failed restore wrote to primary: %v %v", entries, err)
	}
	s, err = openProjectVolumes(t.Context(), d, y, cfg.ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := boundedShutdown(s.close); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{d, ""}, {d, x}, {y, d}} {
		if s, err := openProjectVolumes(t.Context(), pair[0], pair[1], cfg.ids, nil); err == nil {
			t.Fatal(errors.Join(errors.New("missing or swapped member allowed startup"), boundedShutdown(s.close)))
		}
	}
	membership := filepath.Join(y, volumeMembershipFile)
	displacedMembership := filepath.Join(y, "displaced-membership")
	if err := os.Rename(membership, displacedMembership); err != nil {
		t.Fatal(err)
	}
	if s, err := openProjectVolumes(t.Context(), y, "", cfg.ids, nil); err == nil {
		t.Fatal(errors.Join(errors.New("additional member without its membership allowed startup"), boundedShutdown(s.close)))
	}
	if err := os.Rename(displacedMembership, membership); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(y, projectDirectory, "b")
	if err := os.Rename(child, filepath.Join(y, "moved-project")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(child, 0700); err != nil {
		t.Fatal(err)
	}
	if s, err := openProjectVolumes(t.Context(), d, y, cfg.ids, nil); err == nil {
		t.Fatal(errors.Join(errors.New("swapped child allowed startup"), boundedShutdown(s.close)))
	}
}

func TestPendingProjectRegistrationRejectsSwappedOriginal(t *testing.T) {
	p, x, replacement := privateDataDir(t), privateDataDir(t), privateDataDir(t)
	ids := []string{"a"}
	start := func(primary, additional string) {
		t.Helper()
		s, err := openProjectVolumes(t.Context(), primary, additional, ids, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := boundedShutdown(s.close); err != nil {
			t.Fatal(err)
		}
	}
	start(p, x)
	start(replacement, "")
	// Reproduce the durable state after the additional membership record,
	// before its project namespace and catalog have been prepared.
	for _, name := range []string{projectDirectory, projectVolumeCatalog} {
		if err := os.RemoveAll(filepath.Join(x, name)); err != nil {
			t.Fatal(err)
		}
	}
	markPending := func() (err error) {
		primary, err := canonicalVolumePath(p)
		if err != nil {
			return err
		}
		v, err := lockVolume(primary)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, v.owner.Close()) }()
		m, err := v.membership()
		if err != nil {
			return err
		}
		return v.installMembership(m.volumePair, originalVolume, false)
	}
	if err := markPending(); err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(p, projectDirectory, "a")
	displaced := filepath.Join(p, "displaced")
	if err := os.Rename(original, displaced); err != nil {
		t.Fatal(err)
	}
	replacementProject := filepath.Join(replacement, projectDirectory, "a")
	if err := os.Rename(replacementProject, original); err != nil {
		t.Fatal(err)
	}
	if s, err := openProjectVolumes(t.Context(), p, x, ids, nil); err == nil {
		t.Fatal(errors.Join(errors.New("pending registration accepted a swapped original"), boundedShutdown(s.close)))
	}
	if err := os.Rename(original, replacementProject); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(displaced, original); err != nil {
		t.Fatal(err)
	}
	// Pending registration may recover an empty additional owner after a
	// crash, but cannot adopt a replacement that already contains rows.
	other, err := openProjectVolumes(t.Context(), replacement, "", ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	row := store.Row{TS: recoveryStart, Line: "unregistered history"}
	if err := errors.Join(other.projects[0].Append([]byte(volumePayload(t, row)), []store.Row{row}), boundedShutdown(other.close)); err != nil {
		t.Fatal(err)
	}
	extraNS := filepath.Join(x, projectDirectory)
	if err := os.Mkdir(extraNS, 0700); err != nil {
		t.Fatal(err)
	}
	extraProject := filepath.Join(extraNS, "a")
	if err := os.Rename(replacementProject, extraProject); err != nil {
		t.Fatal(err)
	}
	if s, err := openProjectVolumes(t.Context(), p, x, ids, nil); err == nil {
		t.Fatal(errors.Join(errors.New("pending registration adopted unregistered history"), boundedShutdown(s.close)))
	}
	if err := os.Rename(extraProject, replacementProject); err != nil {
		t.Fatal(err)
	}
	start(p, x)
}
