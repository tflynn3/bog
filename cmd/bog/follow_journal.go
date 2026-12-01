package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"bog/internal/store"
	"bog/internal/wal"
)

const journalMaxRecord = 4 << 20

type journalPosition struct {
	Version int    `json:"version"`
	Cursor  string `json:"cursor"`
	Pending bool   `json:"pending"`
	End     string `json:"end,omitempty"`
}
type journalFollower struct {
	selection string
	project   string
	statePath string
	position  journalPosition
	commit    sourceCommit
	writeGate *projectWriteGate
}

func (f *followers) addJournal(path, dir string, commit sourceCommit) error {
	if path != "" {
		var err error
		path, err = filepath.Abs(path)
		if err != nil {
			return err
		}
		path = filepath.Clean(path)
	}
	key := "local"
	if path != "" {
		key = "file:" + path
	}
	hash := sha256.Sum256([]byte(key))
	j := &journalFollower{selection: path, statePath: filepath.Join(dir, "bog-journal-"+hex.EncodeToString(hash[:])+".json"), position: journalPosition{Version: 1}, commit: commit}
	for _, worker := range f.workers {
		if prior, ok := worker.(*journalFollower); ok && prior.statePath == j.statePath {
			return errors.New("duplicate journal selection")
		}
	}
	file, err := os.Open(j.statePath)
	if err == nil {
		b, e := io.ReadAll(io.LimitReader(file, 65537))
		e = errors.Join(e, file.Close())
		if e != nil {
			return e
		}
		if len(b) > 65536 {
			return errors.New("journal checkpoint too large")
		}
		if e = json.Unmarshal(b, &j.position); e != nil {
			return fmt.Errorf("invalid journal checkpoint: %w", e)
		}
		if j.position.Version != 1 || j.position.Pending || j.position.End != "" {
			return errors.New("invalid or pending journal checkpoint; operator recovery required")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f.workers = append(f.workers, j)
	return nil
}
func (j *journalFollower) close() error { return nil }

type boundedJournalError struct{ b []byte }

func (w *boundedJournalError) Write(p []byte) (int, error) {
	n := len(p)
	if len(w.b) < 8192 {
		remaining := 8192 - len(w.b)
		if len(p) > remaining {
			p = p[:remaining]
		}
		w.b = append(w.b, p...)
	}
	return n, nil
}

func decodeJournalRecord(b []byte) (store.Row, string, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		return store.Row{}, "", err
	}
	var cursor, stamp string
	if err := json.Unmarshal(fields["__CURSOR"], &cursor); err != nil || cursor == "" {
		return store.Row{}, "", errors.New("missing journal cursor")
	}
	if err := json.Unmarshal(fields["__REALTIME_TIMESTAMP"], &stamp); err != nil {
		return store.Row{}, "", errors.New("invalid journal timestamp")
	}
	micros, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || micros < 0 {
		return store.Row{}, "", errors.New("invalid journal timestamp")
	}
	var message string
	if err := json.Unmarshal(fields["MESSAGE"], &message); err != nil {
		var values []int
		if e := json.Unmarshal(fields["MESSAGE"], &values); e != nil || values == nil {
			return store.Row{}, "", errors.New("invalid journal MESSAGE")
		}
		raw := make([]byte, len(values))
		for i, v := range values {
			if v < 0 || v > 255 {
				return store.Row{}, "", errors.New("invalid journal MESSAGE byte")
			}
			raw[i] = byte(v)
		}
		message = string(raw)
	}
	if !utf8.ValidString(message) {
		return store.Row{}, "", errors.New("invalid UTF-8 journal MESSAGE")
	}
	row := store.Row{TS: time.Unix(micros/1000000, (micros%1000000)*1000).UTC(), Line: message}
	return row, cursor, nil
}

func (j *journalFollower) run(ctx context.Context) (result error) {
	if j.project != "" {
		defer func() {
			if result != nil {
				selection := "default local journal"
				if j.selection != "" {
					selection = fmt.Sprintf("journal file %q", j.selection)
				}
				result = fmt.Errorf("project %q, %s: %w", j.project, selection, result)
			}
		}()
	}
	for ctx.Err() == nil {
		err := j.readJournal(ctx)
		if err != nil || j.selection != "" {
			return err
		}
		// In default selection, journalctl --follow can imply the current
		// boot and --merge can include remote journals. Poll the unfiltered
		// local selection and seek from the last durable cursor each time.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	return nil
}

func (j *journalFollower) readJournal(ctx context.Context) error {
	args := []string{"--no-pager", "--output=json", "--all", "--lines=all"}
	if j.selection != "" {
		args = append(args, "--follow", "--file", j.selection)
	}
	if j.position.Cursor != "" {
		args = append(args, "--cursor", j.position.Cursor)
	}
	cmd := exec.CommandContext(ctx, "journalctl", args...)
	var stderr boundedJournalError
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return fmt.Errorf("start journalctl: %w", err)
	}
	err = j.consume(ctx, out)
	// CommandContext handles cancellation. A reader error may leave the
	// child blocked writing to the pipe, so stop it before waiting.
	if err != nil {
		if e := cmd.Process.Kill(); e != nil && !errors.Is(e, os.ErrProcessDone) {
			err = errors.Join(err, e)
		}
	}
	waitErr := cmd.Wait()
	if ctx.Err() != nil && err == nil {
		return nil
	}
	if err == nil {
		if waitErr == nil {
			if j.selection == "" {
				return nil
			}
			err = errors.New("journalctl exited unexpectedly")
		} else {
			err = fmt.Errorf("journalctl exited: %w", waitErr)
		}
	} else {
		err = errors.Join(err, waitErr)
	}
	if detail := strings.TrimSpace(string(stderr.b)); detail != "" {
		err = fmt.Errorf("%w; journalctl stderr: %s", err, detail)
	}
	return err
}
func (j *journalFollower) consume(ctx context.Context, out io.Reader) error {
	scanner := bufio.NewScanner(out)
	scanner.Buffer(make([]byte, 4096), journalMaxRecord)
	anchor := j.position.Cursor
	for scanner.Scan() {
		if ctx.Err() != nil {
			return nil
		}
		row, cursor, err := decodeJournalRecord(scanner.Bytes())
		if err != nil {
			return fmt.Errorf("decode journal entry: %w", err)
		}
		if anchor != "" {
			if cursor != anchor {
				return errors.New("journal resume anchor unavailable; operator recovery required")
			}
			anchor = ""
			continue
		}
		payload, err := json.Marshal(row)
		if err != nil {
			return err
		}
		payload = append(payload, '\n')
		if _, err = store.DecodeIngest(payload); err != nil {
			return fmt.Errorf("invalid journal entry: %w", err)
		}
		for {
			if ctx.Err() != nil {
				return nil
			}
			retry, err := j.appendRecord(payload, row, cursor)
			if err != nil {
				return err
			}
			if !retry {
				break
			}
			if !waitForFollowPoll(ctx) {
				return nil
			}
		}
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		return err
	}
	if anchor != "" && ctx.Err() == nil {
		return errors.New("journal resume anchor unavailable; operator recovery required")
	}
	return nil
}

// appendRecord returns retry for a proven refusal, leaving the cursor unchanged.
func (j *journalFollower) appendRecord(payload []byte, row store.Row, cursor string) (bool, error) {
	if j.writeGate != nil {
		if !j.writeGate.TryAcquire() {
			return true, nil
		}
		defer j.writeGate.Release()
	}
	old := j.position
	pending := old
	pending.Pending = true
	pending.End = cursor
	if err := writeFollowCheckpoint(j.statePath, pending); err != nil {
		return false, fmt.Errorf("publish pending journal checkpoint; operator recovery required: %w", err)
	}
	// Once pending is durable, finish the admitted commit even during shutdown.
	if err := j.commit(context.Background(), payload, []store.Row{row}); err != nil {
		if errors.Is(err, wal.ErrUncertain) {
			return false, fmt.Errorf("ambiguous journal append; operator recovery required: %w", err)
		}
		if restoreErr := writeFollowCheckpoint(j.statePath, old); restoreErr != nil {
			return false, fmt.Errorf("restore journal checkpoint; operator recovery required: %w", errors.Join(err, restoreErr))
		}
		if errors.Is(err, wal.ErrCapacity) || errors.Is(err, syscall.ENOSPC) {
			return true, nil
		}
		return false, fmt.Errorf("journal append refused: %w", err)
	}
	next := journalPosition{Version: 1, Cursor: cursor}
	if err := writeFollowCheckpoint(j.statePath, next); err != nil {
		return false, fmt.Errorf("publish journal checkpoint; operator recovery required: %w", err)
	}
	j.position = next
	return false, nil
}
