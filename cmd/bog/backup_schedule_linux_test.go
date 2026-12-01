package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"bog/internal/backup"
	"bog/internal/httpapi"
)

func TestBackupIntervalFlags(t *testing.T) {
	for _, tc := range []struct {
		name, diagnostic string
		args             []string
		want             time.Duration
	}{
		{name: "omitted"},
		{name: "manual only", args: []string{"-backup-dir", "backups"}},
		{name: "duration", args: []string{"-backup-interval=1m2.5s", "-project-config=p", "-backup-dir=b"}, want: 62500 * time.Millisecond},
		{name: "zero", args: []string{"-backup-interval=0s", "-project-config=p", "-backup-dir=b"}, diagnostic: "must be positive"},
		{name: "negative", args: []string{"-backup-interval=-1ns", "-project-config=p", "-backup-dir=b"}, diagnostic: "must be positive"},
		{name: "malformed", args: []string{"-backup-interval=1", "-project-config=p", "-backup-dir=b"}, diagnostic: "invalid value"},
		{name: "needs backup directory", args: []string{"-project-config=p", "-backup-interval=1s"}, diagnostic: "requires -backup-dir"},
		{name: "needs project configuration", args: []string{"-backup-dir=b", "-backup-interval=1s"}, diagnostic: "requires -project-config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := parseFlags(tc.args, io.Discard)
			if tc.diagnostic == "" {
				if err != nil || c.backupInterval != tc.want {
					t.Fatalf("interval = %s, %v, want %s", c.backupInterval, err, tc.want)
				}
			} else if err == nil || !strings.Contains(err.Error(), "-backup-interval") || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("parse: %v, want %q", err, tc.diagnostic)
			}
		})
	}
}

func newScheduleTestState(t *testing.T) *backupScheduleState {
	t.Helper()
	primary, err := lockVolume(privateDataDir(t))
	requireCheckpointOK(t, err)
	t.Cleanup(func() { requireCheckpointOK(t, primary.owner.Close()) })
	state, err := loadBackupSchedule(primary)
	requireCheckpointOK(t, err)
	return state
}

func TestBackupScheduleDelaysFirstAttemptAndSkipsManualContention(t *testing.T) {
	state := newScheduleTestState(t)
	parent := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		admitted, finishManual := make(chan struct{}), make(chan struct{})
		var names []string
		receipt := backup.Receipt{Rows: 2, RecoveryPoint: strings.Repeat("a", 64)}
		s := backupScheduler{
			service: newBackupService(parent, func(ctx context.Context, path string) (backup.Receipt, error) {
				name := filepath.Base(path)
				names = append(names, name)
				if name == "manual" {
					close(admitted)
					select {
					case <-finishManual:
					case <-ctx.Done():
						return backup.Receipt{}, ctx.Err()
					}
				}
				return receipt, nil
			}),
			state: state, verify: func(context.Context, string) (backup.Receipt, error) { return receipt, nil },
		}
		const interval = time.Minute
		go s.run(ctx, interval)
		time.Sleep(interval - time.Nanosecond)
		synctest.Wait()
		if len(names) != 0 {
			t.Fatalf("backup started before the first interval: %v", names)
		}
		manualDone := startBackupTestRequest(t, ctx, s.service.handler(ctx), `{"name":"manual"}`)
		<-admitted
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if len(names) != 1 || *state.snapshot() != (httpapi.BackupScheduleStatus{}) {
			t.Fatalf("busy tick changed schedule: %v, %+v", names, state.snapshot())
		}
		close(finishManual)
		out := awaitBackupResponse(t, manualDone)
		if out.Code != http.StatusCreated || readBackupReceipt(t, out) != receipt || *state.snapshot() != (httpapi.BackupScheduleStatus{}) {
			t.Fatalf("manual response/state = %d %s %+v", out.Code, out.Body, state.snapshot())
		}
		time.Sleep(interval)
		synctest.Wait()
		got := state.snapshot().LatestVerified
		if len(names) != 2 || got == nil || got.Name != names[1] || got.Rows != receipt.Rows || got.RecoveryPoint != receipt.RecoveryPoint {
			t.Fatalf("scheduled names = %v, verified = %+v", names, got)
		}
	})
}

func TestBackupScheduleHoldsSlotThroughVerificationAndCancels(t *testing.T) {
	state := newScheduleTestState(t)
	parent := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	verifying, done := make(chan struct{}), make(chan struct{})
	receipt := backup.Receipt{Rows: 4, RecoveryPoint: strings.Repeat("a", 64)}
	s := backupScheduler{
		service: newBackupService(parent, func(context.Context, string) (backup.Receipt, error) { return receipt, nil }),
		state:   state,
		verify: func(ctx context.Context, _ string) (backup.Receipt, error) {
			close(verifying)
			<-ctx.Done()
			return backup.Receipt{}, ctx.Err()
		},
	}
	go func() {
		defer close(done)
		s.runOnce(ctx)
	}()
	select {
	case <-verifying:
	case <-ctx.Done():
		t.Fatal("backup did not start verification")
	}
	manual := backupTestRequest(ctx, s.service.handler(ctx), http.MethodPost, "/backups", `{"name":"manual"}`)
	if manual.Code != http.StatusServiceUnavailable || manual.Body.String() != "backup already in progress\n" {
		t.Fatalf("manual during verification = %d %s", manual.Code, manual.Body)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled backup did not exit")
	}
	if *state.snapshot() != (httpapi.BackupScheduleStatus{}) {
		t.Fatalf("canceled backup changed status: %+v", state.snapshot())
	}
	if _, err := state.primary.root.Stat(backupScheduleFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled backup changed durable state: %v", err)
	}
	if !s.service.tryAcquire() {
		t.Fatal("canceled backup held the slot")
	}
	s.service.release()
}

func TestBackupScheduleIndependentOutcomes(t *testing.T) {
	state := newScheduleTestState(t)
	receipt := backup.Receipt{Rows: 7, RecoveryPoint: strings.Repeat("a", 64)}
	s := backupScheduler{service: newBackupService(t.TempDir(), nil), state: state}
	var wantVerified *httpapi.VerifiedBackupStatus
	var wantFailure *httpapi.FailedBackupStatus
	for _, tc := range []struct {
		name, reason string
		exportErr    error
		verified     backup.Receipt
		verifyErr    error
	}{
		{name: "verified", verified: receipt},
		{name: "row mismatch", verified: backup.Receipt{Rows: 6, RecoveryPoint: receipt.RecoveryPoint}, reason: backupReceiptMismatch},
		{name: "digest mismatch", verified: backup.Receipt{Rows: 7, RecoveryPoint: strings.Repeat("b", 64)}, reason: backupReceiptMismatch},
		{name: "source ENOSPC", exportErr: fmt.Errorf("source /private/path: %w", syscall.ENOSPC), reason: backupExportFailed},
		{name: "destination ENOSPC", exportErr: errors.Join(backup.ErrPublicationUncertain, backup.ErrDestinationFull), reason: backupDestinationFull},
		{name: "verify failure", verifyErr: errors.New("bad /private/path"), reason: backupVerificationFailed},
		{name: "verified again", verified: receipt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.service.export = func(context.Context, string) (backup.Receipt, error) { return receipt, tc.exportErr }
			s.verify = func(context.Context, string) (backup.Receipt, error) {
				if tc.exportErr != nil {
					t.Error("verification ran after export failed")
				}
				return tc.verified, tc.verifyErr
			}
			s.runOnce(t.Context())
			got := state.snapshot()
			if tc.reason == "" {
				v := got.LatestVerified
				if v == nil || !backup.ValidDestinationName(v.Name) || v.Rows != receipt.Rows || v.RecoveryPoint != receipt.RecoveryPoint ||
					v.VerifiedAt.IsZero() || wantVerified != nil && v.Name == wantVerified.Name {
					t.Fatalf("verified = %+v", v)
				}
				wantVerified = v
			} else {
				f := got.LatestFailure
				if f == nil || !backup.ValidDestinationName(f.Name) || f.FailedAt.IsZero() || f.Reason != tc.reason ||
					wantFailure != nil && f.Name == wantFailure.Name {
					t.Fatalf("failure = %+v, want reason %q", f, tc.reason)
				}
				wantFailure = f
			}
			want := &httpapi.BackupScheduleStatus{LatestVerified: wantVerified, LatestFailure: wantFailure}
			reloaded, err := loadBackupSchedule(state.primary)
			requireCheckpointOK(t, err)
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(reloaded.snapshot(), want) {
				t.Fatalf("in-memory or reloaded outcome differs from %+v", want)
			}
		})
	}
}

func TestBackupScheduleRecoversCommittedStateAndPreservesSnapshotOnError(t *testing.T) {
	for _, name := range []string{backupScheduleFile, backupScheduleStage} {
		if backup.ValidDestinationName(name) {
			t.Fatalf("manual backup could claim schedule metadata name %q", name)
		}
	}
	state := newScheduleTestState(t)
	root := state.primary.root
	want := &httpapi.BackupScheduleStatus{LatestVerified: &httpapi.VerifiedBackupStatus{
		Name: "first", RecoveryPoint: strings.Repeat("a", 64), VerifiedAt: time.Now().UTC(),
	}}
	requireCheckpointOK(t, state.publish(t.Context(), want))
	requireCheckpointOK(t, writeMembershipFile(root, backupScheduleStage, []byte(`{"version":`)))
	reloaded, err := loadBackupSchedule(state.primary)
	requireCheckpointOK(t, err)
	if got := reloaded.snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("interrupted stage masked committed status: %+v", got)
	}
	next := reloaded.snapshot()
	next.LatestVerified.Name = "second"
	requireCheckpointOK(t, reloaded.publish(t.Context(), next))
	if _, err := root.Lstat(backupScheduleStage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("successful retry left stage: %v", err)
	}
	requireCheckpointOK(t, root.Mkdir(backupScheduleStage, 0700))
	rejected := reloaded.snapshot()
	rejected.LatestVerified.Name = "third"
	if err := reloaded.publish(t.Context(), rejected); err == nil {
		t.Fatal("unsafe stage accepted")
	}
	onDisk, err := readBackupSchedule(root)
	requireCheckpointOK(t, err)
	if !reflect.DeepEqual(reloaded.snapshot(), next) || !reflect.DeepEqual(&onDisk, next) {
		t.Fatal("failed publication replaced prior state")
	}
}

func TestSharedListenerScheduledBackups(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	projectConfig := strings.Replace(validProjectFixture, `"accounts":{`, `"accounts":{"backup":{"password":"fixture-backup","backup":true,"grants":{}},`, 1)
	configPath := writeProjectFixture(t, projectConfig, 0600)
	primary, additional := privateDataDir(t), privateDataDir(t)
	destination := privateDataDir(t)
	var filler string
	if mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT"); mount != "" {
		var fs syscall.Statfs_t
		requireCheckpointOK(t, syscall.Statfs(mount, &fs))
		const tmpfsMagic = 0x01021994
		if fs.Type != tmpfsMagic || fs.Frsize <= 0 || fs.Blocks > (256<<20)/uint64(fs.Frsize) {
			t.Fatalf("want a dedicated tmpfs of at most 256 MiB: %+v", fs)
		}
		destination, filler = eventTestDiskPaths(t, mount)
	}
	address, client := startupTestAddress(t)
	baseFlags := []string{"-project-config", configPath, "-backup-dir", destination}
	for _, tc := range []struct {
		provided []string
		missing  string
	}{
		{[]string{"-project-config", configPath}, "-backup-dir"},
		{[]string{"-backup-dir", destination}, "-project-config"},
	} {
		flags := append([]string{"-backup-interval", "1s"}, tc.provided...)
		if logs := runFailingStartup(t, binary, primary, client, 2, flags...); !strings.Contains(logs, "requires "+tc.missing) {
			t.Fatalf("missing flag %s diagnostic: %s", tc.missing, logs)
		}
	}
	start := func(flags ...string) *child {
		t.Helper()
		p := startChild(t, binary, primary, address.String(), "", append(baseFlags, flags...)...)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		waitForCrashTestHealth(t, ctx, client, p, address.Port)
		return p
	}
	stop := func(p *child) {
		t.Helper()
		if err := p.signalAndWait(t, syscall.SIGTERM, 4*time.Second); err != nil {
			t.Fatalf("shutdown: %v: %s", err, p.logs.String())
		}
	}
	request := func(method, path, user, password, payload string, want int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, client.base+path, strings.NewReader(payload))
		requireCheckpointOK(t, err)
		req.Header.Set("Content-Type", "application/json")
		if user != "" {
			req.SetBasicAuth(user, password)
		}
		resp, err := client.http.Do(req)
		requireCheckpointOK(t, err)
		body := serviceResponse(t, resp)
		if resp.StatusCode != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, resp.StatusCode, body, want)
		}
		return body
	}
	status := func() *httpapi.BackupScheduleStatus {
		t.Helper()
		body := request(http.MethodGet, "/statusz", "monitor", "fixture-monitor", "", http.StatusOK)
		var fields map[string]json.RawMessage
		requireCheckpointOK(t, json.Unmarshal(body, &fields))
		var result *httpapi.BackupScheduleStatus
		requireCheckpointOK(t, json.Unmarshal(fields["backup_schedule"], &result))
		return result
	}
	waitStatus := func(p *child, ready func(*httpapi.BackupScheduleStatus) bool) *httpapi.BackupScheduleStatus {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			got := status()
			if got != nil && ready(got) {
				return got
			}
			if time.Now().After(deadline) {
				t.Fatalf("scheduled status did not arrive: %+v\n%s", got, p.logs.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	ingest := func(project, user, password, ts, line string) {
		t.Helper()
		body := fmt.Sprintf("{\"ts\":%q,\"line\":%q}\n", ts, line)
		request(http.MethodPost, "/projects/"+project+"/ingest", user, password, body, http.StatusNoContent)
	}
	a := func(ts, line string) { ingest("a", "svc", "fixture-secret", ts, line) }
	b := func(ts, line string) { ingest("b", "ops", "fixture-ops", ts, line) }

	p := start()
	a("2026-01-02T00:00:00Z", "primary a")
	b("2026-01-02T00:00:00Z", "primary b")
	if got := status(); got != nil {
		t.Fatalf("disabled status = %+v", got)
	}
	request(http.MethodGet, "/backups", "backup", "fixture-backup", "", http.StatusMethodNotAllowed)
	request(http.MethodPost, "/backups", "monitor", "fixture-monitor", `{"name":"manual"}`, http.StatusForbidden)
	body := request(http.MethodPost, "/backups", "backup", "fixture-backup", `{"name":"manual"}`, http.StatusCreated)
	var manual backup.Receipt
	requireCheckpointOK(t, json.Unmarshal(body, &manual))
	verified, err := verifyBackupCommand(t.Context(), filepath.Join(destination, "manual"))
	requireCheckpointOK(t, err)
	if got := status(); got != nil || manual != verified || manual.Rows != 2 {
		t.Fatalf("manual receipts = %+v / %+v, disabled status = %+v", manual, verified, got)
	}
	stop(p)

	p = start("-additional-data-dir", additional, "-backup-interval", "1s")
	request(http.MethodGet, "/statusz", "", "", "", http.StatusUnauthorized)
	request(http.MethodGet, "/statusz", "backup", "fixture-backup", "", http.StatusForbidden)
	a("2026-01-02T00:00:01Z", "additional a")
	b("2026-01-02T00:00:01Z", "additional b")
	records := waitStatus(p, func(s *httpapi.BackupScheduleStatus) bool {
		return s.LatestVerified != nil && s.LatestVerified.Rows == 4 && s.LatestFailure == nil
	})
	if filler != "" {
		fillEventTestDisk(t, filler)
		failed := waitStatus(p, func(s *httpapi.BackupScheduleStatus) bool { return s.LatestFailure != nil })
		if failed.LatestFailure.Reason != "Backup destination is full" || !reflect.DeepEqual(failed.LatestVerified, records.LatestVerified) {
			t.Fatalf("full destination changed verified state or misreported failure: %+v / %+v", failed.LatestVerified, failed.LatestFailure)
		}
		a("2026-01-02T00:00:02Z", "during failure")
		requireCheckpointOK(t, os.Remove(filler))
		records = waitStatus(p, func(s *httpapi.BackupScheduleStatus) bool { return s.LatestVerified.Rows == 5 })
		if !reflect.DeepEqual(records.LatestFailure, failed.LatestFailure) {
			t.Fatalf("successful retry replaced failure: %+v", records.LatestFailure)
		}
	}
	stop(p)
	root, err := os.OpenRoot(primary)
	requireCheckpointOK(t, err)
	committed, err := readBackupSchedule(root)
	requireCheckpointOK(t, errors.Join(err, root.Close()))
	records = &committed
	bundle := filepath.Join(destination, records.LatestVerified.Name)
	verified, err = verifyBackupCommand(t.Context(), bundle)
	requireCheckpointOK(t, err)
	if verified.Rows != records.LatestVerified.Rows || verified.RecoveryPoint != records.LatestVerified.RecoveryPoint {
		t.Fatalf("verified bundle = %+v, status = %+v", verified, records.LatestVerified)
	}
	restored, err := restoreBackupCommand(t.Context(), bundle, privateDataDir(t), privateDataDir(t))
	requireCheckpointOK(t, err)
	if restored != verified {
		t.Fatalf("restore receipt = %+v, want %+v", restored, verified)
	}
	mismatch := append(baseFlags, "-additional-data-dir", privateDataDir(t), "-backup-interval", "1s")
	if logs := runFailingStartup(t, binary, primary, client, 1, mismatch...); !strings.Contains(logs, "registered member") {
		t.Fatalf("mismatched roots diagnostic: %s", logs)
	}
	p = start("-additional-data-dir", additional, "-backup-interval", "1m")
	if got := status(); !reflect.DeepEqual(got, records) {
		t.Fatalf("restart schedule = %+v, want %+v", got, records)
	}
	stop(p)
	p = start("-additional-data-dir", additional)
	if got := status(); got != nil {
		t.Fatalf("disabled schedule exposed prior records: %+v", got)
	}
	stop(p)

	requireCheckpointOK(t, os.WriteFile(filepath.Join(primary, backupScheduleFile), []byte(`{"version":3}`), 0600))
	logs := runFailingStartup(t, binary, primary, client, 1, append(baseFlags, "-additional-data-dir", additional, "-backup-interval", "1s")...)
	if !strings.Contains(logs, "invalid backup schedule state") {
		t.Fatalf("malformed committed state diagnostic: %s", logs)
	}
}
