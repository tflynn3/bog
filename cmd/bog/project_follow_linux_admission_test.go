//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
	"bog/internal/wal"
)

func TestFollowerWriteAdmissionRetryAndShutdown(t *testing.T) {
	for _, source := range []string{"file", "journal"} {
		t.Run(source, func(t *testing.T) {
			gate := &projectWriteGate{limit: 1}
			if !gate.TryAcquire() {
				t.Fatal("could not hold initial write slot")
			}
			entered, finish := make(chan struct{}), make(chan struct{})
			defer func() {
				// Unblock a pending commit even if an assertion fails.
				select {
				case <-finish:
				default:
					close(finish)
				}
			}()
			wantLine := "2026-01-02T00:00:01Z worker ready"
			commit := func(ctx context.Context, _ []byte, rows []store.Row) error {
				close(entered)
				<-finish
				if len(rows) != 1 || rows[0].Line != wantLine {
					t.Errorf("unexpected follower rows: %+v", rows)
				}
				return ctx.Err()
			}
			dir := t.TempDir()
			var run func(context.Context) error
			var statePath string
			var wantOffset int64
			var wantCursor string
			switch source {
			case "file":
				path := filepath.Join(dir, "worker.log")
				if err := os.WriteFile(path, []byte(wantLine+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
				d, err := openFollowFile(path, dir)
				if err != nil {
					t.Fatal(err)
				}
				f := &fileFollower{source: d, commit: commit, writeGate: gate}
				t.Cleanup(func() {
					if err := f.close(); err != nil {
						t.Error(err)
					}
				})
				run, statePath, wantOffset = f.run, d.statePath, int64(len(wantLine)+1)
			case "journal":
				statePath, wantCursor = filepath.Join(dir, "journal.json"), "next"
				j := &journalFollower{statePath: statePath, position: journalPosition{Version: 1}, commit: commit, writeGate: gate}
				run = func(ctx context.Context) error {
					return j.consume(ctx, strings.NewReader(journalRecord(wantCursor, wantLine)))
				}
			}
			start := func() (context.CancelFunc, func()) {
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan struct{})
				var err error
				go func() {
					defer close(done)
					err = run(ctx)
				}()
				wait := func() {
					t.Helper()
					select {
					case <-done:
						if err != nil {
							t.Errorf("follower stopped: %v", err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("follower did not stop")
					}
				}
				t.Cleanup(func() { cancel(); wait() })
				return cancel, wait
			}
			waitRefusals := func(min uint64) {
				t.Helper()
				waitForProjectWriteCondition(t, 3*time.Second, "follower acquisition refusal", func() bool {
					return gate.snapshot().Refused >= min
				})
			}
			cancel, wait := start()
			waitRefusals(2)
			cancel()
			wait()
			refused := gate.snapshot()
			if !refused.AtLimit || refused.InFlight != 1 {
				t.Fatalf("waiting follower changed the slot owner's state: %+v", refused)
			}
			if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("waiting follower touched its checkpoint: %v", err)
			}

			cancel, wait = start()
			waitRefusals(refused.Refused + 1)
			gate.Release()
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("follower skipped the refused record")
			}
			b, err := os.ReadFile(statePath)
			if err != nil || !strings.Contains(string(b), `"pending":true`) || !gate.snapshot().AtLimit {
				t.Fatalf("checkpoint during admitted append = %s (%v), gate = %+v", b, err, gate.snapshot())
			}
			cancel()
			close(finish)
			wait()
			b, err = os.ReadFile(statePath)
			if err != nil {
				t.Fatal(err)
			}
			var pos struct {
				Pending bool   `json:"pending"`
				Offset  int64  `json:"offset"`
				Cursor  string `json:"cursor"`
			}
			if err := json.Unmarshal(b, &pos); err != nil || pos.Pending || pos.Offset != wantOffset || pos.Cursor != wantCursor {
				t.Fatalf("checkpoint after shutdown = %s (%v)", b, err)
			}
			if got := gate.snapshot(); got.InFlight != 0 || got.AtLimit {
				t.Fatalf("follower left an admitted write after shutdown: %+v", got)
			}
		})
	}
}

func TestFollowerWriteAdmissionAfterAppendFailure(t *testing.T) {
	for _, source := range []string{"file", "journal"} {
		for _, tc := range []struct {
			name        string
			appendErr   error
			wantRetry   bool
			wantPending bool
		}{
			{"capacity", wal.ErrCapacity, true, false},
			{"disk full", syscall.ENOSPC, true, false},
			{"terminal refusal", syscall.EIO, false, false},
			{"uncertain", errors.Join(wal.ErrUncertain, syscall.ENOSPC), false, true},
		} {
			t.Run(source+"/"+tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "source.json")
				gate := &projectWriteGate{limit: 1}
				calls := 0
				commit := func(context.Context, []byte, []store.Row) error {
					calls++
					got, err := os.ReadFile(path)
					if err != nil || !strings.Contains(string(got), `"pending":true`) || !gate.snapshot().AtLimit {
						t.Errorf("append began with checkpoint=%s error=%v gate=%+v", got, err, gate.snapshot())
					}
					return tc.appendErr
				}
				var retry bool
				var err error
				switch source {
				case "file":
					f := fileFollower{source: sourceDescriptor{statePath: path, position: followPosition{Version: 1, Offset: 10}},
						commit: commit, writeGate: gate}
					retry, err = f.appendLine(t.Context(), nil, store.Row{}, 20)
					if f.source.position.Offset != 10 {
						t.Errorf("failed append advanced offset to %d", f.source.position.Offset)
					}
				case "journal":
					j := journalFollower{statePath: path, position: journalPosition{Version: 1, Cursor: "old"},
						commit: commit, writeGate: gate}
					retry, err = j.appendRecord(nil, store.Row{}, "new")
					if j.position.Cursor != "old" {
						t.Errorf("failed append advanced cursor to %s", j.position.Cursor)
					}
				}
				if calls != 1 || retry != tc.wantRetry || (tc.wantRetry && err != nil) || (!tc.wantRetry && !errors.Is(err, tc.appendErr)) {
					t.Fatalf("append returned retry=%t, err=%v after %d commits", retry, err, calls)
				}
				state, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var saved struct {
					Pending bool   `json:"pending"`
					Offset  int64  `json:"offset"`
					Cursor  string `json:"cursor"`
				}
				if err := json.Unmarshal(state, &saved); err != nil || saved.Pending != tc.wantPending ||
					(source == "file" && saved.Offset != 10) || (source == "journal" && saved.Cursor != "old") {
					t.Fatalf("checkpoint after declined append=%s (%v)", state, err)
				}
				if got := gate.snapshot(); got.AtLimit || got.InFlight != 0 || got.Refused != 0 {
					t.Fatalf("slot state after append failure: %+v", got)
				}
			})
		}
	}
}
