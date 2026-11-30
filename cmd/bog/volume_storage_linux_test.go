//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
)

const volumeBounds = "start=2026-01-02T00:00:00Z&end=2026-01-02T00:01:00Z"

func buildVolumeTestBinary(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "bog")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build Bog: %v\n%s", err, out)
	}
	return binary
}

func volumePayload(t *testing.T, rows ...store.Row) string {
	t.Helper()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	return b.String()
}

func TestVolumeRegistrationRetry(t *testing.T) {
	for _, stage := range []string{"original-stage", "original-metadata-stage", "original-pending", "additional-stage", "additional-complete", "original-completion-stage", "complete"} {
		t.Run(stage, func(t *testing.T) {
			a, b := privateDataDir(t), privateDataDir(t)
			seed := store.Row{TS: eventEpoch, Line: "acknowledged before expansion"}
			s, err := openRetained(a)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(appendUpgradeBatch(s.Append, volumePayload(t, seed)), closeStartupStorage(s)); err != nil {
				t.Fatal(err)
			}
			func() {
				original, err := lockVolume(a)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := original.owner.Close(); err != nil {
						t.Error(err)
					}
				}()
				additional, err := lockVolume(b)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := additional.owner.Close(); err != nil {
						t.Error(err)
					}
				}()
				pair := volumePair{Original: original.member, Additional: additional.member, Cutoff: 1}
				torn := func(v *lockedVolume) {
					t.Helper()
					if err := v.root.WriteFile(volumeMembershipStage, []byte("{"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				switch stage {
				case "original-stage":
					torn(original)
					return
				case "original-metadata-stage":
					if err := writeDirectoryMembership(original.root, []byte("{")); err != nil {
						t.Fatal(err)
					}
					return
				}
				if err := original.installMembership(pair, originalVolume, false); err != nil {
					t.Fatal(err)
				}
				if stage == "original-pending" {
					return
				}
				if stage == "additional-stage" {
					torn(additional)
					return
				}
				if err := additional.installMembership(pair, additionalVolume, true); err != nil {
					t.Fatal(err)
				}
				switch stage {
				case "original-completion-stage":
					torn(original)
				case "complete":
					if err := original.installMembership(pair, originalVolume, true); err != nil {
						t.Fatal(err)
					}
				}
			}()

			if single, err := openRetained(a); err == nil {
				t.Fatalf("lone original opened at stage %q: %v", stage, closeStartupStorage(single))
			}
			for i := 0; i < 2; i++ {
				owner, err := openExpandedStorage(t.Context(), a, b, nil)
				if err != nil {
					t.Fatal(err)
				}
				check := func() {
					defer func() {
						if err := owner.close(t.Context()); err != nil {
							t.Error(err)
						}
					}()
					for _, member := range []*retained{owner.original, owner.active} {
						m, err := readMembership(member.root)
						if err != nil || m == nil || m.Cutoff != 1 || !m.Complete {
							t.Fatalf("membership = %+v, %v", m, err)
						}
					}
					want := uint64(i)
					if got, err := retainedNextOrdinal(t.Context(), owner.active); err != nil || got != want {
						t.Fatalf("additional next ordinal = %d, %v, want %d", got, err, want)
					}
					if err := appendUpgradeBatch(owner.active.Append, volumePayload(t, seed)); err != nil {
						t.Fatal(err)
					}
				}
				check()
			}
		})
	}
}

func TestVolumeNestedAdditionalAllocation(t *testing.T) {
	a := privateDataDir(t)
	b := filepath.Join(a, "added")
	if err := os.Mkdir(b, 0700); err != nil {
		t.Fatal(err)
	}
	owner, err := openExpandedStorage(t.Context(), a, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := owner.close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	total, err := dataDirectoryAllocation(t.Context(), owner.original.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := owner.allocatedBytes(t.Context(), owner.active.dir); err != nil || got != total {
		t.Fatalf("combined allocation = %d, %v, want %d", got, err, total)
	}
}

func TestVolumeStartupRefusesIncompleteInputs(t *testing.T) {
	binary := buildVolumeTestBinary(t)
	a, b := privateDataDir(t), privateDataDir(t)
	_, client := startupTestAddress(t)
	rename := func(from, to string) {
		t.Helper()
		if err := os.Rename(from, to); err != nil {
			t.Fatal(err)
		}
	}
	assertRefusal := func(dir, affected, diagnostic string, args ...string) string {
		t.Helper()
		msg := runFailingStartup(t, binary, dir, client, 1, args...)
		if !strings.Contains(msg, affected) || !strings.Contains(msg, diagnostic) {
			t.Fatalf("diagnostic %q, want %q and %q", msg, affected, diagnostic)
		}
		return msg
	}
	hidden := filepath.Join(filepath.Dir(b), "dirty-entry")
	if err := os.WriteFile(filepath.Join(b, ".keep"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	assertRefusal(a, b, "must be empty", "-additional-data-dir", b)
	rename(filepath.Join(b, ".keep"), hidden)
	original, err := openRetained(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(appendUpgradeBatch(original.Append, volumePayload(t, store.Row{TS: eventEpoch, Line: "original row"})), closeStartupStorage(original)); err != nil {
		t.Fatal(err)
	}
	owner, err := openExpandedStorage(t.Context(), a, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	missingReference := filepath.Join(t.TempDir(), "missing.ndjson")
	assertRefusal(a, a, "lock", "-export-stopped")
	assertRefusal(b, b, "lock", "-verify-upgrade-from", missingReference)
	if err := errors.Join(appendUpgradeBatch(owner.active.Append, volumePayload(t, store.Row{TS: eventEpoch, Line: "additional row"})), owner.close(t.Context())); err != nil {
		t.Fatal(err)
	}

	const exportRefusal = "stopped export requires a single-directory database (multi-volume database"
	const verifyRefusal = "upgrade verification requires a single-directory database (multi-volume database"
	for _, test := range []struct {
		name, dir, affected, diagnostic string
		args                            []string
	}{
		{"lone A", a, b, "multi-volume", nil},
		{"lone B", b, a, "multi-volume", nil},
		{"roles swapped", b, a, "registered as additional", []string{"-additional-data-dir", a}},
		{"export original", a, a, exportRefusal, []string{"-export-stopped"}},
		{"export additional", b, b, exportRefusal, []string{"-export-stopped"}},
		{"export expanded", a, b, exportRefusal, []string{"-export-stopped", "-additional-data-dir", b}},
		{"verify original", a, a, verifyRefusal, []string{"-verify-upgrade-from", missingReference}},
		{"verify additional", b, b, verifyRefusal, []string{"-verify-upgrade-from", missingReference}},
		{"verify expanded", a, b, verifyRefusal, []string{"-verify-upgrade-from", missingReference, "-additional-data-dir", b}},
	} {
		t.Run(test.name, func(t *testing.T) {
			msg := assertRefusal(test.dir, test.affected, test.diagnostic, test.args...)
			if test.name == "lone A" || test.name == "lone B" {
				if !strings.Contains(msg, test.dir) || !strings.Contains(msg, "must be supplied together") {
					t.Fatalf("diagnostic %q, want supplied path %q and flag guidance", msg, test.dir)
				}
			}
		})
	}
	for _, path := range []string{a, b} {
		t.Run("missing or replaced "+filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			moved := filepath.Join(filepath.Dir(path), "moved")
			rename(path, moved)
			assertRefusal(a, path, "no such file", "-additional-data-dir", b)
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			if path == b {
				assertRefusal(a, b, "identity changed", "-additional-data-dir", b)
			}
			// A copied marker alone cannot authorize a replacement inode.
			data, err := os.ReadFile(filepath.Join(moved, volumeMembershipFile))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, volumeMembershipFile), data, 0600); err != nil {
				t.Fatal(err)
			}
			assertRefusal(a, path, "identity changed", "-additional-data-dir", b)
			if err := os.RemoveAll(path); err != nil {
				t.Fatal(err)
			}
			rename(moved, path)
		})
	}
	marker := filepath.Join(b, volumeMembershipFile)
	rename(marker, filepath.Join(filepath.Dir(b), "lost-marker"))
	assertRefusal(a, b, "missing its membership record", "-additional-data-dir", b)
}

func TestVolumeSearchAndMappedCrashRecovery(t *testing.T) {
	a, b := privateDataDir(t), privateDataDir(t)
	binary := buildVolumeTestBinary(t)
	addr, client := startupTestAddress(t)
	rules := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(rules, []byte(shippedMappings), 0600); err != nil {
		t.Fatal(err)
	}
	var rows = []store.Row{
		{TS: eventEpoch.Add(2 * time.Second), Line: "local-auth user=Alice status=1 ip=192.0.2.11"},
		{TS: eventEpoch.Add(2 * time.Second), Line: "local-auth user=Alex status=1 ip=192.0.2.11"},
		{TS: eventEpoch.Add(time.Second), Line: "local-auth user=Early status=1 ip=192.0.2.33"},
		{TS: eventEpoch.Add(2 * time.Second), Line: "local-auth user=Bea status=1 ip=192.0.2.22"},
		{TS: eventEpoch.Add(2 * time.Second), Line: "local-auth user=Backfill status=1 ip=192.0.2.22"},
	}
	start := func(expanded bool) *child {
		t.Helper()
		flags := []string{"-ocsf-mappings", rules}
		if expanded {
			flags = append(flags, "-additional-data-dir", b, "-backup-dir", filepath.Dir(b))
		}
		p := startChild(t, binary, a, addr.String(), "", flags...)
		client.waitReady(t, p)
		return p
	}
	post := func(rows ...store.Row) {
		t.Helper()
		client.expect(t, http.MethodPost, "/ingest", volumePayload(t, rows...), http.StatusNoContent)
	}
	p := start(false)
	post(rows[:2]...)
	p.stop(t)
	p = start(true)
	post(rows[2:4]...)
	status := readDatabaseStatus(t, client)
	if status.ActiveWriteDirectory != b || status.FilesystemAvailableBytes == nil || *status.FilesystemAvailableBytes == 0 {
		t.Fatalf("expanded /statusz = %+v", status)
	}
	_, home := client.expectResponse(t, http.MethodGet, "/", "", http.StatusOK)
	if got := browserStatusField(t, home, "active-write-directory"); got != b {
		t.Fatalf("browser write directory = %q, want %q", got, b)
	}
	client.expect(t, http.MethodPost, "/backups", "{", http.StatusBadRequest)
	body := client.expect(t, http.MethodPost, "/backups", `{"name":"expanded"}`, http.StatusServiceUnavailable)
	if string(body) != "live backup unavailable for multi-volume database\n" {
		t.Fatalf("expanded backup response = %q", body)
	}
	if _, err := os.Lstat(filepath.Join(filepath.Dir(b), "expanded")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup created output or failed to stat: %v", err)
	}

	const query = "/query?" + volumeBounds + "&limit=1"
	page := func(params string, want store.Row) string {
		t.Helper()
		h, body := client.expectResponse(t, http.MethodGet, query+params, "", http.StatusOK)
		requireRawEventRows(t, bytes.NewReader(body), []store.Row{want})
		return h.Get("Bog-Next-Cursor")
	}
	held := page("&page=1", rows[2])
	if held == "" {
		t.Fatal("first page did not carry a cursor")
	}
	post(rows[4])
	param := "&cursor=" + url.QueryEscape(held)
	next := page(param, rows[0])
	if replay := page(param, rows[0]); replay != next {
		t.Fatalf("cursor replay changed continuation: %q != %q", replay, next)
	}
	next = page("&cursor="+url.QueryEscape(next), rows[1])
	if end := page("&cursor="+url.QueryEscape(next), rows[3]); end != "" {
		t.Fatalf("post-capture backfill appeared in old capture: %q", end)
	}
	for range 2 {
		client.expect(t, http.MethodDelete, query+param, "", http.StatusNoContent)
	}
	client.expect(t, http.MethodGet, query+param, "", http.StatusGone)

	killErr := p.signalAndWait(t, syscall.SIGKILL, 5*time.Second)
	var exit *exec.ExitError
	if !errors.As(killErr, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("kill Bog: %v", killErr)
	}
	p = start(true)
	defer p.stop(t)
	order := []int{2, 0, 1, 3, 4}
	var raw []store.Row
	var events []wantLocalEvent
	users := []string{"Alice", "Alex", "Early", "Bea", "Backfill"}
	for _, i := range order {
		raw = append(raw, rows[i])
		ip := strings.TrimPrefix(strings.Fields(rows[i].Line)[3], "ip=")
		events = append(events, wantLocalEvent{rows[i], fmt.Sprintf(`{"class_uid":3002,"src_endpoint":{"ip":%q},"user":{"name":%q},"status_id":1}`, ip, users[i])})
	}
	requireRawEventRows(t, bytes.NewReader(client.expect(t, http.MethodGet, "/query?"+volumeBounds, "", http.StatusOK)), raw)
	requireLocalEvents(t, client.expect(t, http.MethodGet, "/events?"+volumeBounds+"&class_uid=3002", "", http.StatusOK), events)
}

func TestVolumeInitialHistoricalEventRecovery(t *testing.T) {
	testVolumeInitialHistoricalEventRecovery(t, "")
}

func TestVolumeHistoricalENOSPC(t *testing.T) {
	mount := os.Getenv("SLIPWAY_PARAM_ENOSPC_MOUNT")
	if mount == "" {
		t.Skip("requires a private tmpfs via SLIPWAY_PARAM_ENOSPC_MOUNT")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(mount, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != 0x01021994 || fs.Frsize <= 0 || fs.Blocks > (256<<20)/uint64(fs.Frsize) || fs.Bavail != fs.Blocks {
		t.Fatalf("expected an empty private tmpfs of at most 256 MiB: %+v", fs)
	}
	testVolumeInitialHistoricalEventRecovery(t, mount)
}

func testVolumeInitialHistoricalEventRecovery(t *testing.T, mount string) {
	t.Helper()
	var a, filler string
	if mount == "" {
		a = privateDataDir(t)
	} else {
		a, filler = eventTestDiskPaths(t, mount)
	}
	b := privateDataDir(t)
	historical := []store.Row{eventTestRow(1, "/target"), eventTestRow(2, "/target")}
	s, err := openRetained(a)
	if err != nil {
		t.Fatal(err)
	}
	err = func() error {
		if err := appendUpgradeBatch(s.Append, volumePayload(t, historical[0])); err != nil {
			return err
		}
		if err := s.compact(t.Context(), compactionJob{cutoff: 1}); err != nil {
			return err
		}
		return appendUpgradeBatch(s.Append, volumePayload(t, historical[1]))
	}()
	if err := errors.Join(err, closeStartupStorage(s)); err != nil {
		t.Fatal(err)
	}
	expand := func() *servingStorage {
		t.Helper()
		s, err := openExpandedStorage(t.Context(), a, b, nil)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	// Force both indexes to rebuild on first expansion.
	indexes, err := filepath.Glob(filepath.Join(a, "*.events"))
	if err != nil || len(indexes) == 0 {
		t.Fatalf("historical event sidecars = %v, %v", indexes, err)
	}
	for _, name := range indexes {
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
	}
	if filler != "" {
		fillEventTestDisk(t, filler)
	}
	firstNewRow := eventTestRow(3, "/target")
	first := expand()
	if !first.original.EventIndexReady() {
		t.Error("historical event search unavailable after first expansion")
	}
	if err := errors.Join(appendUpgradeBatch(first.active.Append, volumePayload(t, firstNewRow)), first.close(t.Context())); err != nil {
		t.Fatal(err)
	}
	for _, name := range indexes {
		if _, err := os.Stat(filepath.Join(b, historicalEventCacheName, filepath.Base(name))); err != nil {
			t.Fatalf("rebuilt sidecar missing on B: %v", err)
		}
		if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rebuilt sidecar on A: %v", err)
		}
	}
	if filler != "" {
		requireEventTestFreeBlocks(t, a, 0)
	}
	owner := expand()
	probe, err := owner.active.root.Open(".")
	if err != nil {
		t.Fatal(errors.Join(err, owner.close(t.Context())))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cfg := config{maxResponseBytes: 1 << 20, queryConcurrency: 2, queryWorkBudget: defaultRetainedQueryWork}
	handler, api := newStorageHandler(ctx, cfg, owner, probe, false)
	owner.startMaintenance(false)
	t.Cleanup(func() {
		cancel()
		owner.stopMaintenance()
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := errors.Join(api.Close(ctx), probe.Close(), owner.close(ctx)); err != nil {
			t.Error(err)
		}
	})
	check := func(w *httptest.ResponseRecorder, want int) {
		t.Helper()
		if w.Code != want {
			t.Fatalf("response %d %q, want %d", w.Code, w.Body, want)
		}
	}
	active := eventTestRow(4, "/target")
	wantRows := append(slices.Clone(historical), firstNewRow, active)
	check(eventRequest(t, handler, http.MethodGet, "/ready"), http.StatusOK)
	check(eventRequest(t, handler, http.MethodPost, "/ingest", active), http.StatusNoContent)
	raw := eventRequest(t, handler, http.MethodGet, "/query?"+volumeBounds)
	check(raw, http.StatusOK)
	requireRawEventRows(t, raw.Body, wantRows)
	events := eventRequest(t, handler, http.MethodGet, eventURL)
	check(events, http.StatusOK)
	for _, row := range wantRows {
		if !bytes.Contains(events.Body.Bytes(), []byte(fmt.Sprintf(`"line":%s`, strings.TrimSpace(volumePayloadLine(t, row.Line))))) {
			t.Fatalf("events missing %q: %s", row.Line, events.Body)
		}
	}
	status := eventRequest(t, handler, http.MethodGet, "/statusz")
	check(status, http.StatusOK)
	var db httpapi.DatabaseStatus
	if err := json.NewDecoder(status.Body).Decode(&db); err != nil {
		t.Fatal(err)
	}
	if db.ActiveWriteDirectory != b || db.WriteStatus != httpapi.WriteReady || db.FilesystemAvailableBytes == nil ||
		*db.FilesystemAvailableBytes == 0 || db.EventSearchStatus != httpapi.EventSearchReady {
		t.Fatalf("status after expansion = %+v", db)
	}
	if filler != "" {
		requireEventTestFreeBlocks(t, a, 0)
	}
}

func volumePayloadLine(t *testing.T, line string) string {
	t.Helper()
	data, err := json.Marshal(line)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
