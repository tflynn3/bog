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
	"unicode/utf8"

	"bog/internal/store"
	"bog/internal/wal"
)

const followMaxLine = 256 << 10

type fileFollower struct {
	source    sourceDescriptor
	commit    sourceCommit
	writeGate *projectWriteGate
	owner     *followers
	project   string
}

func (f *fileFollower) close() error {
	if f.source.file == nil {
		return nil
	}
	return f.source.file.Close()
}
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
		if d.file == nil {
			return nil
		}
		info, err := d.file.Stat()
		if err != nil {
			return fmt.Errorf("stat source: %w", err)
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
			switched, err := f.handoff()
			if err != nil {
				return err
			}
			if switched {
				continue
			}
			if !waitForFollowPoll(ctx) {
				return nil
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
		retry, err := f.appendLine(ctx, payload, row, d.position.Offset+int64(i)+1)
		if err != nil {
			return err
		}
		if retry && !waitForFollowPoll(ctx) {
			return nil
		}
	}
	return nil
}

// handoff runs only after all complete lines currently available have drained.
func (f *fileFollower) handoff() (bool, error) {
	d := &f.source
	next, info, err := openRegularFollow(d.path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	dev, ino, err := followIdentity(info)
	if err != nil {
		return false, errors.Join(err, next.Close())
	}
	if dev == d.position.Device && ino == d.position.Inode {
		return false, next.Close()
	}
	// Recheck the old descriptor after opening the replacement before switching.
	oldInfo, err := d.file.Stat()
	if err != nil {
		return false, errors.Join(err, next.Close())
	}
	if oldInfo.Size() < d.position.Offset {
		return false, errors.Join(errors.New("source truncated below checkpoint"), next.Close())
	}
	if oldInfo.Size() > d.position.Offset {
		buf := make([]byte, followMaxLine+1)
		n, e := d.file.ReadAt(buf, d.position.Offset)
		if e != nil && !errors.Is(e, io.EOF) {
			return false, errors.Join(e, next.Close())
		}
		if bytes.IndexByte(buf[:n], '\n') >= 0 {
			return false, next.Close()
		}
	}
	current, err := os.Stat(d.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, next.Close()
		}
		return false, errors.Join(err, next.Close())
	}
	if !os.SameFile(current, info) {
		return false, next.Close()
	}
	if f.owner != nil {
		f.owner.mu.Lock()
		defer f.owner.mu.Unlock()
		if other := f.owner.identities[[2]uint64{dev, ino}]; other != nil && other != f {
			return false, errors.Join(errors.New("duplicate follow-file replacement"), next.Close())
		}
	}
	pos := followPosition{Version: 1, Device: dev, Inode: ino}
	if err := writeFollowPosition(d.statePath, pos); err != nil {
		return false, errors.Join(fmt.Errorf("publish replacement checkpoint: %w", err), next.Close())
	}
	old := d.file
	if f.owner != nil {
		delete(f.owner.identities, [2]uint64{d.position.Device, d.position.Inode})
		f.owner.identities[[2]uint64{dev, ino}] = f
	}
	d.file, d.info, d.position = next, info, pos
	return true, old.Close()
}

// appendLine returns retry for a proven refusal, leaving the offset unchanged.
func (f *fileFollower) appendLine(ctx context.Context, payload []byte, row store.Row, end int64) (bool, error) {
	if ctx.Err() != nil {
		return false, nil
	}
	if f.writeGate != nil {
		if !f.writeGate.TryAcquire() {
			return true, nil
		}
		defer f.writeGate.Release()
	}
	d := &f.source
	old := d.position
	pending := old
	pending.Pending = true
	pending.End = end
	if err := writeFollowPosition(d.statePath, pending); err != nil {
		return false, fmt.Errorf("publish pending checkpoint; operator recovery required: %w", err)
	}
	// Once pending is durable, finish the admitted commit even during shutdown.
	if err := f.commit(context.Background(), payload, []store.Row{row}); err != nil {
		if errors.Is(err, wal.ErrUncertain) {
			return false, fmt.Errorf("ambiguous append; pending checkpoint requires operator recovery: %w", err)
		}
		if restoreErr := writeFollowPosition(d.statePath, old); restoreErr != nil {
			return false, fmt.Errorf("restore checkpoint after refusal; operator recovery required: %w", errors.Join(err, restoreErr))
		}
		if errors.Is(err, wal.ErrCapacity) || errors.Is(err, syscall.ENOSPC) {
			return true, nil
		}
		return false, fmt.Errorf("append refused: %w", err)
	}
	next := old
	next.Offset = end
	if err := writeFollowPosition(d.statePath, next); err != nil {
		return false, fmt.Errorf("committed append but checkpoint publication failed; operator recovery required: %w", err)
	}
	d.position = next
	return false, nil
}
