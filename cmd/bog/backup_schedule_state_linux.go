package main

import (
	"bytes"
	"context"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"syscall"

	"bog/internal/backup"
	"bog/internal/httpapi"
)

const (
	// Reserve both names even when -backup-dir points at the primary root.
	backupScheduleFile  = ".bog-backup-v1-schedule.json"
	backupScheduleStage = ".bog-backup-v1-schedule.tmp"
	maxScheduleBytes    = 4 << 10
)

type backupScheduleRecord struct {
	Version int `json:"version"`
	httpapi.BackupScheduleStatus
}

// backupScheduleState borrows the primary volume for the lifetime of the
// listener. The scheduler is its sole writer.
type backupScheduleState struct {
	primary *lockedVolume
	latest  atomic.Pointer[httpapi.BackupScheduleStatus]
}

func loadBackupSchedule(primary *lockedVolume) (*backupScheduleState, error) {
	snapshot, err := readBackupSchedule(primary.root)
	if err != nil {
		return nil, fmt.Errorf("read backup schedule state: %w", err)
	}
	state := &backupScheduleState{primary: primary}
	state.latest.Store(&snapshot)
	return state, nil
}

func readBackupSchedule(root *os.Root) (_ httpapi.BackupScheduleStatus, err error) {
	f, err := root.OpenFile(backupScheduleFile, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return httpapi.BackupScheduleStatus{}, nil
	}
	if err != nil {
		return httpapi.BackupScheduleStatus{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return httpapi.BackupScheduleStatus{}, err
	}
	if info.Mode() != 0600 || validateMembershipInfo(info) != nil {
		return httpapi.BackupScheduleStatus{}, errors.New("unsafe backup schedule state file")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxScheduleBytes+1))
	if err != nil {
		return httpapi.BackupScheduleStatus{}, err
	}
	var record backupScheduleRecord
	if len(data) > maxScheduleBytes || strictjson.Unmarshal(data, &record, strictjson.RejectUnknownMembers(true)) != nil ||
		record.Version != 1 || !validScheduleStatus(record.BackupScheduleStatus) {
		return httpapi.BackupScheduleStatus{}, errors.New("invalid backup schedule state")
	}
	// Require all fields, including zero rows and the explicit nulls for
	// outcomes yet to occur, in the format written by the publisher.
	canonical, err := json.Marshal(record)
	if err != nil {
		return httpapi.BackupScheduleStatus{}, err
	}
	if !bytes.Equal(data, canonical) {
		return httpapi.BackupScheduleStatus{}, errors.New("noncanonical backup schedule state")
	}
	return record.BackupScheduleStatus, nil
}

func validScheduleStatus(status httpapi.BackupScheduleStatus) bool {
	if v := status.LatestVerified; v != nil {
		if !backup.ValidDestinationName(v.Name) || !backupDigestPattern.MatchString(v.RecoveryPoint) || v.VerifiedAt.IsZero() {
			return false
		}
	}
	if f := status.LatestFailure; f != nil {
		if !backup.ValidDestinationName(f.Name) || f.FailedAt.IsZero() {
			return false
		}
		switch f.Reason {
		case backupDestinationFull, backupDestinationUnavailable, backupExportFailed, backupVerificationFailed, backupReceiptMismatch:
		default:
			return false
		}
	}
	return true
}

func (s *backupScheduleState) snapshot() *httpapi.BackupScheduleStatus {
	snapshot := *s.latest.Load()
	if snapshot.LatestVerified != nil {
		snapshot.LatestVerified = new(*snapshot.LatestVerified)
	}
	if snapshot.LatestFailure != nil {
		snapshot.LatestFailure = new(*snapshot.LatestFailure)
	}
	return &snapshot
}

// publish takes ownership of next only after the rename and directory sync.
func (s *backupScheduleState) publish(ctx context.Context, next *httpapi.BackupScheduleStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.Marshal(backupScheduleRecord{Version: 1, BackupScheduleStatus: *next})
	if err != nil {
		return err
	}
	root := s.primary.root
	// A process interrupted before rename can leave a partial stage. The
	// committed file is the only source of state on restart.
	if info, err := root.Lstat(backupScheduleStage); err == nil {
		if info.Mode() & ^os.FileMode(0600) != 0 || validateMembershipInfo(info) != nil {
			return errors.New("unsafe backup schedule staging file")
		}
		if err := root.Remove(backupScheduleStage); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := writeMembershipFile(root, backupScheduleStage, data); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		if cleanupErr := root.Remove(backupScheduleStage); cleanupErr != nil {
			return errors.Join(err, cleanupErr)
		}
		return err
	}
	if err := root.Rename(backupScheduleStage, backupScheduleFile); err != nil {
		return err
	}
	if err := s.primary.dir.Sync(); err != nil {
		return err
	}
	s.latest.Store(next)
	return nil
}
