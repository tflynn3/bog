package main

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"bog/internal/store"
)

func TestFollowFileRestartAndPartial(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	first := "2026-01-01T19:00:01-05:00 worker café  "
	partial := "2026-01-02T00:00:02.123456789Z api ready"
	if err := os.WriteFile(path, []byte(first+"\n"+partial), 0600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var rows []store.Row
	commit := func(_ context.Context, payload []byte, batch []store.Row) error {
		decoded, err := store.DecodeIngest(payload)
		if err != nil {
			return err
		}
		if len(decoded) != len(batch) {
			t.Fatal("batch mismatch")
		}
		mu.Lock()
		rows = append(rows, batch...)
		mu.Unlock()
		return nil
	}
	start := func() *followers {
		f, err := prepareFollowers(&followFlags{path}, dir, commit)
		if err != nil {
			t.Fatal(err)
		}
		f.start()
		return f
	}
	wait := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			count := len(rows)
			mu.Unlock()
			if count >= n {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("waiting for %d rows", n)
	}
	stop := func(f *followers) {
		t.Helper()
		f.stop()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
		defer cancel()
		if err := f.wait(ctx); err != nil {
			t.Fatal(err)
		}
		if err := f.workerError(); err != nil {
			t.Fatal(err)
		}
		if err := f.close(); err != nil {
			t.Fatal(err)
		}
	}
	f := start()
	wait(1)
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	if len(rows) != 1 || rows[0].Line != first || rows[0].TS.UTC().Format(time.RFC3339) != "2026-01-02T00:00:01Z" {
		t.Fatalf("rows: %+v", rows)
	}
	mu.Unlock()
	out, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = out.WriteString("\n"); err != nil {
		t.Fatal(err)
	}
	if err = out.Close(); err != nil {
		t.Fatal(err)
	}
	wait(2)
	stop(f)
	out, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = out.WriteString("2026-01-02T00:00:03Z stopped\n"); err != nil {
		t.Fatal(err)
	}
	if err = out.Close(); err != nil {
		t.Fatal(err)
	}
	f = start()
	wait(3)
	stop(f)
	mu.Lock()
	defer mu.Unlock()
	if len(rows) != 3 || rows[1].Line != partial || rows[2].Line != "2026-01-02T00:00:03Z stopped" {
		t.Fatalf("rows: %+v", rows)
	}
}

func TestFollowFileIdentityAndPending(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input")
	if err := os.WriteFile(path, []byte("2026-01-02T00:00:00Z x\n"), 0600); err != nil {
		t.Fatal(err)
	}
	d, err := openFollowFile(path, dir)
	if err != nil {
		t.Fatal(err)
	}
	pending := d.position
	pending.Pending = true
	pending.End = 1
	if err = writeFollowPosition(d.statePath, pending); err != nil {
		t.Fatal(err)
	}
	if err = d.file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = openFollowFile(path, dir); err == nil {
		t.Fatal("pending commit accepted")
	}
	pending.Pending = false
	pending.Offset = 1
	pending.End = 0
	if err = writeFollowPosition(d.statePath, pending); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	resumed, err := openFollowFile(path, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(resumed.info, d.info) {
		t.Fatal("did not resume renamed file")
	}
	if err := resumed.file.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFollowRotationRestartAndPause(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	state := t.TempDir()
	lines := []string{"2026-01-02T00:00:01Z A", "2026-01-02T00:00:02Z B", "2026-01-02T00:00:02Z C", "2026-01-02T00:00:03Z D"}
	if err := os.WriteFile(path, []byte(lines[0]+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var rows []string
	commit := func(_ context.Context, _ []byte, batch []store.Row) error {
		mu.Lock()
		defer mu.Unlock()
		rows = append(rows, batch[0].Line)
		return nil
	}
	start := func() *followers {
		t.Helper()
		f, err := prepareFollowers(&followFlags{path}, state, commit)
		if err != nil {
			t.Fatal(err)
		}
		f.start()
		return f
	}
	wait := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			count := len(rows)
			mu.Unlock()
			if count >= n {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("waiting for %d rows", n)
	}
	stop := func(f *followers) {
		t.Helper()
		f.stop()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := f.wait(ctx); err != nil {
			t.Fatal(err)
		}
		if err := f.workerError(); err != nil {
			t.Fatal(err)
		}
		if err := f.close(); err != nil {
			t.Fatal(err)
		}
	}
	appendLine := func(p, line string) {
		t.Helper()
		file, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteString(line + "\n"); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	f := start()
	wait(1)
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * followPoll)
	appendLine(path+".1", lines[1])
	if err := os.WriteFile(path, []byte(lines[2]+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	wait(3)
	stop(f)
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}
	appendLine(path, lines[3])
	f = start()
	wait(4)
	stop(f)
	mu.Lock()
	defer mu.Unlock()
	for i := range lines {
		if len(rows) != len(lines) || rows[i] != lines[i] {
			t.Fatalf("rows: %v", rows)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	f, err := prepareFollowers(&followFlags{path}, state, commit)
	if err != nil {
		t.Fatal(err)
	}
	var offsets []int64
	f.visitPausedFiles(func(_, p string, offset int64) {
		if p != path {
			t.Errorf("path %s", p)
		}
		offsets = append(offsets, offset)
	})
	if len(offsets) != 1 || offsets[0] == 0 {
		t.Fatalf("paused: %v", offsets)
	}
	if err := f.close(); err != nil {
		t.Fatal(err)
	}
}
