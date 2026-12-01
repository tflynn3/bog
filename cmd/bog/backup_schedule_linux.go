package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"bog/internal/backup"
	"bog/internal/httpapi"
)

const (
	backupDestinationFull        = "Backup destination is full"
	backupDestinationUnavailable = "Backup destination is unavailable"
	backupExportFailed           = "Backup export failed"
	backupVerificationFailed     = "Backup verification failed"
	backupReceiptMismatch        = "Backup receipt did not match verification"
)

func validateBackupInterval(fs *flag.FlagSet, c config) error {
	var set bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "backup-interval" {
			set = true
		}
	})
	if !set {
		return nil
	}
	switch {
	case c.backupInterval <= 0:
		return errors.New("-backup-interval must be positive")
	case c.projectConfig == "":
		return errors.New("-backup-interval requires -project-config")
	case c.upgrade.backupDir == "":
		return errors.New("-backup-interval requires -backup-dir")
	default:
		return nil
	}
}

type backupScheduler struct {
	service *backupService
	state   *backupScheduleState
	verify  backupOperation
}

func (s backupScheduler) run(ctx context.Context, interval time.Duration) {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.runOnce(ctx)
			timer.Reset(interval)
		}
	}
}

func (s backupScheduler) runOnce(ctx context.Context) {
	if ctx.Err() != nil || !s.service.tryAcquire() {
		return
	}
	defer s.service.release()
	name, receipt, reason, err := s.createVerifiedBackup(ctx)
	if ctx.Err() != nil {
		return
	}
	next := s.state.snapshot()
	completedAt := time.Now().UTC()
	if err != nil {
		log.Printf("scheduled backup %q: %v", name, err)
		next.LatestFailure = &httpapi.FailedBackupStatus{Name: name, FailedAt: completedAt, Reason: reason}
	} else {
		next.LatestVerified = &httpapi.VerifiedBackupStatus{
			Name: name, Rows: receipt.Rows, RecoveryPoint: receipt.RecoveryPoint, VerifiedAt: completedAt,
		}
	}
	if err := s.state.publish(ctx, next); err != nil && err != ctx.Err() {
		log.Printf("persist backup schedule state for %q: %v", name, err)
	}
}

func (s backupScheduler) createVerifiedBackup(ctx context.Context) (name string, receipt backup.Receipt, reason string, err error) {
	name = scheduledBackupName()
	parent, err := os.OpenFile(s.service.parent, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return name, backup.Receipt{}, backupDestinationUnavailable, err
	}
	defer func() {
		if closeErr := parent.Close(); closeErr != nil {
			if err == nil {
				reason = backupDestinationUnavailable
			}
			err = errors.Join(err, closeErr)
		}
	}()
	// Export and verification must address the same parent even if the
	// configured pathname changes during the run.
	dir := pinnedFollowerDirectory(parent)
	var dest string
	for attempt := range 8 {
		dest = filepath.Join(dir, name)
		_, err := os.Lstat(dest)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return name, backup.Receipt{}, backupDestinationUnavailable, err
		}
		if attempt == 7 {
			return name, backup.Receipt{}, backupDestinationUnavailable, errors.New("could not allocate a unique backup name")
		}
		name = scheduledBackupName()
	}
	exported, err := s.service.export(backup.WithNewDestination(ctx), dest)
	if err != nil {
		if errors.Is(err, backup.ErrDestinationFull) {
			return name, backup.Receipt{}, backupDestinationFull, err
		}
		return name, backup.Receipt{}, backupExportFailed, err
	}
	if err := ctx.Err(); err != nil {
		return name, backup.Receipt{}, backupVerificationFailed, err
	}
	verified, err := s.verify(ctx, dest)
	if err != nil {
		return name, backup.Receipt{}, backupVerificationFailed, err
	}
	if exported != verified || !backupDigestPattern.MatchString(verified.RecoveryPoint) {
		return name, backup.Receipt{}, backupReceiptMismatch, errors.New("export and verification receipts differ or are invalid")
	}
	return name, verified, "", nil
}

func scheduledBackupName() string {
	return "scheduled-" + time.Now().UTC().Format("20060102T150405Z") + "-" + strings.ToLower(rand.Text())
}
