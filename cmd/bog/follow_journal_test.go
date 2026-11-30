package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bog/internal/store"
	"bog/internal/wal"
)

func journalRecord(cursor, message string) string {
	return fmt.Sprintf(`{"__CURSOR":%q,"__REALTIME_TIMESTAMP":"1700000000123456","MESSAGE":%q}`, cursor, message) + "\n"
}
func TestJournalDecode(t *testing.T) {
	row, cursor, err := decodeJournalRecord([]byte(journalRecord("cursor", "hello \t\n")))
	if err != nil || cursor != "cursor" || row.Line != "hello \t\n" || row.TS.UnixMicro() != 1700000000123456 {
		t.Fatalf("row=%+v cursor=%q err=%v", row, cursor, err)
	}
	row, _, err = decodeJournalRecord([]byte(`{"__CURSOR":"c","__REALTIME_TIMESTAMP":"1","MESSAGE":[195,169,32]}`))
	if err != nil || row.Line != "é " {
		t.Fatalf("row=%+v err=%v", row, err)
	}
	if _, _, err = decodeJournalRecord([]byte(`{"__CURSOR":"c","__REALTIME_TIMESTAMP":"1","MESSAGE":[255]}`)); err == nil {
		t.Fatal("invalid UTF-8 accepted")
	}
}
func TestJournalResumeAndFence(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	var rows []store.Row
	j := journalFollower{statePath: state, position: journalPosition{Version: 1, Cursor: "a"}, commit: func(_ context.Context, _ []byte, r []store.Row) error { rows = append(rows, r...); return nil }}
	if err := j.consume(context.Background(), strings.NewReader(journalRecord("a", "old")+journalRecord("b", "new"))); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Line != "new" || j.position.Cursor != "b" {
		t.Fatalf("rows=%v position=%+v", rows, j.position)
	}
	if err := j.consume(context.Background(), strings.NewReader(journalRecord("c", "wrong"))); err == nil {
		t.Fatal("missing anchor accepted")
	}
	j.position = journalPosition{Version: 1}
	j.commit = func(context.Context, []byte, []store.Row) error { return wal.ErrUncertain }
	if err := j.consume(context.Background(), strings.NewReader(journalRecord("c", "uncertain"))); err == nil {
		t.Fatal("uncertain append accepted")
	}
	b, err := os.ReadFile(state)
	if err != nil || !strings.Contains(string(b), `"pending":true`) {
		t.Fatalf("state=%s err=%v", b, err)
	}
}
func TestJournalCapacityRetry(t *testing.T) {
	calls := 0
	j := journalFollower{statePath: filepath.Join(t.TempDir(), "state"), position: journalPosition{Version: 1}, commit: func(context.Context, []byte, []store.Row) error {
		calls++
		if calls == 1 {
			return wal.ErrCapacity
		}
		return nil
	}}
	if err := j.consume(context.Background(), strings.NewReader(journalRecord("a", "x"))); err != nil || calls != 2 || j.position.Cursor != "a" {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}
func TestJournalIdleCancellation(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "journalctl")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexec sleep 60\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	ctx, cancel := context.WithCancel(context.Background())
	j := journalFollower{}
	done := make(chan error, 1)
	go func() { done <- j.run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("child did not stop")
	}
}
func TestJournalFlags(t *testing.T) {
	c, err := parseFlags([]string{"-follow-journal", "-journal-file", "a"}, os.Stderr)
	if err != nil || !c.followJournal || c.journalFile != "a" {
		t.Fatalf("config=%+v err=%v", c, err)
	}
	if _, err = parseFlags([]string{"-journal-file", "a"}, os.Stderr); err == nil {
		t.Fatal("journal-file without follow accepted")
	}
}
