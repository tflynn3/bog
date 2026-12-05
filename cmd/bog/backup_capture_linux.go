package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/wal"
)

type backupRecoveryView struct{ *recoveryView }

func (v backupRecoveryView) Point() backup.RecoveryPoint {
	return backup.RecoveryPoint(v.recoveryView.Point())
}

type archiveBackupView struct {
	backupRecoveryView
	ctx    context.Context
	reader *history.Reader
}

func (v archiveBackupView) OpenSegment(name string) (io.ReadCloser, error) {
	remote, err := v.reader.OpenArchivedSegment(v.ctx, name)
	if remote != nil || err != nil {
		return remote, err
	}
	return v.recoveryView.OpenSegment(name)
}

func (s *retained) exportBackup(ctx context.Context, destination string) (receipt backup.Receipt, err error) {
	s.mu.Lock()
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	if err != nil {
		return backup.Receipt{}, err
	}
	defer func() {
		if closeErr := view.close(); closeErr != nil {
			receipt = backup.Receipt{}
			err = errors.Join(err, fmt.Errorf("release backup capture: %w", closeErr))
		}
		s.signalMaintenance()
	}()

	if err := prepareBackupCapture(ctx, view); err != nil {
		return backup.Receipt{}, err
	}
	local := backupRecoveryView{&view.recoveryView}
	var source backup.RecoveryView = local
	if s.policy.archive != nil {
		source = archiveBackupView{backupRecoveryView: local, ctx: ctx, reader: view.reader}
	}
	return backup.ExportRecoveryViewWithReceipt(ctx, source, destination, wal.MaxTailBytes)
}

func prepareBackupCapture(ctx context.Context, view *retainedView) error {
	size := view.point.CommittedEnd - view.point.CoveredOffset
	if size < 0 || size > wal.MaxTailBytes {
		return fmt.Errorf("backup suffix size %d outside WAL limit: %w", size, checkpoint.ErrExhausted)
	}
	// Retained captures already carry the exact digest from the selector.
	// The ordinary WAL needs one streaming pass over its pinned suffix.
	if view.name == ordinaryManifest {
		sum, err := digestBackupSuffix(ctx, &view.recoveryView, size)
		if err != nil {
			return fmt.Errorf("hash ordinary backup suffix: %w", err)
		}
		view.point.SuffixSHA256 = sum
	}
	return nil
}

func digestBackupSuffix(ctx context.Context, view *recoveryView, size int64) (_ [sha256.Size]byte, err error) {
	r, err := view.OpenSuffix()
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	h := sha256.New()
	n, err := io.Copy(h, backupContextReader{ctx, r})
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	if n != size {
		return [sha256.Size]byte{}, io.ErrUnexpectedEOF
	}
	return [sha256.Size]byte(h.Sum(nil)), ctx.Err()
}

type backupContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r backupContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
