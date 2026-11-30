package wal

import (
	"errors"
	"os"

	"bog/internal/ingest"
)

// DirectoryOwner holds the same pinned directory lock used by runtime and
// stopped operations. Use it to validate storage before opening its WAL.
type DirectoryOwner struct{ locked lockedDirectory }

func LockDirectory(path string) (*DirectoryOwner, error) {
	d, err := openLockedDirectory(path)
	if err != nil {
		return nil, err
	}
	return &DirectoryOwner{locked: d}, nil
}

// Directory returns borrowed handles valid until Close or Recover.
func (d *DirectoryOwner) Directory() (*os.Root, *os.File) {
	return d.locked.root, d.locked.dir
}

// SyncParent makes the pinned directory's entry durable before it can be
// named by a membership record in a different filesystem.
func (d *DirectoryOwner) SyncParent() error {
	if d.locked.dir == nil {
		return os.ErrClosed
	}
	return syncOwnerParent(d.locked.dir)
}

func (d *DirectoryOwner) Close() error {
	if d.locked.dir == nil {
		return nil
	}
	locked := d.locked
	d.locked = lockedDirectory{}
	return locked.close()
}

// Recover consumes the owner, even on failure, and transfers its handles
// to the WAL on success. Neither Recover nor Close may run concurrently.
func (d *DirectoryOwner) Recover(projector *ingest.EventProjector, recover func(*Log) error) (*Log, error) {
	locked := d.locked
	if locked.dir == nil {
		return nil, errors.New("directory owner already consumed")
	}
	d.locked = lockedDirectory{}
	return recoverOwner(locked, nil, projector, recover)
}
