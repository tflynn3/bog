package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"syscall"
	"time"
	"unicode/utf8"

	"bog/internal/store"
	"bog/internal/wal"
)

const followMaxLine = 256 << 10
const followPoll = 200 * time.Millisecond

type fileFollower struct {
	source sourceDescriptor
	commit sourceCommit
}

func (f *fileFollower) close() error { return f.source.file.Close() }
func (f *fileFollower) run(ctx context.Context) error {
	err := f.follow(ctx)
	if err != nil {
		log.Printf("follow-file %q stopped: %v", f.source.path, err)
	}
	return err
}
func (f *fileFollower) follow(ctx context.Context) error {
	d := &f.source
	for ctx.Err() == nil {
		info, err := os.Stat(d.path)
		if err != nil {
			return fmt.Errorf("stat source: %w", err)
		}
		if !os.SameFile(info, d.info) {
			return errors.New("source replaced; operator intervention required")
		}
		if info.Size() < d.position.Offset {
			return errors.New("source truncated below checkpoint; operator intervention required")
		}
		buf := make([]byte, followMaxLine+1)
		n, readErr := d.file.ReadAt(buf, d.position.Offset)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read source: %w", readErr)
		}
		buf = buf[:n]
		i := bytes.IndexByte(buf, '\n')
		if i < 0 {
			if len(buf) > followMaxLine {
				return fmt.Errorf("line at byte %d exceeds %d bytes", d.position.Offset, followMaxLine)
			}
			timer := time.NewTimer(followPoll)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return nil
			case <-timer.C:
			}
			continue
		}
		raw := buf[:i]
		if !utf8.Valid(raw) {
			return fmt.Errorf("invalid UTF-8 at byte %d", d.position.Offset)
		}
		sep := bytes.IndexByte(raw, ' ')
		if sep <= 0 {
			return fmt.Errorf("missing timestamp and space at byte %d", d.position.Offset)
		}
		ts, err := store.ParseTime(string(raw[:sep]))
		if err != nil {
			return fmt.Errorf("invalid timestamp at byte %d: %w", d.position.Offset, err)
		}
		row := store.Row{TS: ts, Line: string(raw)}
		payload, err := json.Marshal(row)
		if err != nil {
			return err
		}
		payload = append(payload, '\n')
		if _, err = store.DecodeIngest(payload); err != nil {
			return fmt.Errorf("invalid record at byte %d: %w", d.position.Offset, err)
		}
		old := d.position
		pending := old
		pending.Pending = true
		pending.End = old.Offset + int64(i) + 1
		if err = writeFollowPosition(d.statePath, pending); err != nil {
			return fmt.Errorf("publish pending checkpoint; operator recovery required: %w", err)
		}
		// Once pending is durable, finish the admitted commit even during shutdown.
		err = f.commit(context.Background(), payload, []store.Row{row})
		if err != nil {
			if errors.Is(err, wal.ErrUncertain) {
				return fmt.Errorf("ambiguous append; pending checkpoint requires operator recovery: %w", err)
			}
			if e := writeFollowPosition(d.statePath, old); e != nil {
				return fmt.Errorf("restore checkpoint after refusal; operator recovery required: %w", errors.Join(err, e))
			}
			if errors.Is(err, wal.ErrCapacity) || errors.Is(err, syscall.ENOSPC) {
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(followPoll):
					continue
				}
			}
			return fmt.Errorf("append refused: %w", err)
		}
		next := old
		next.Offset = pending.End
		if err = writeFollowPosition(d.statePath, next); err != nil {
			return fmt.Errorf("committed append but checkpoint publication failed; operator recovery required: %w", err)
		}
		d.position = next
	}
	return nil
}
