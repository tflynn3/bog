package main

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"bog/internal/httpapi"
)

func TestBackupOutcomeDirectorySyncFailure(t *testing.T) {
	state := newScheduleTestState(t)
	verifiedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	verified := &httpapi.BackupScheduleStatus{LatestVerified: &httpapi.VerifiedBackupStatus{
		Name: "scheduled-verified", Rows: 2, RecoveryPoint: strings.Repeat("a", 64), VerifiedAt: verifiedAt,
	}}
	requireCheckpointOK(t, state.publish(t.Context(), verified))
	failed := state.snapshot()
	failed.LatestFailure = &httpapi.FailedBackupStatus{
		Name: "scheduled-failed", FailedAt: verifiedAt.Add(time.Minute), Reason: backupDestinationFull,
	}

	// Keep the pinned root open for the file operations but fail its final
	// directory sync, after the replacement has been renamed into place.
	primary := state.primary
	closedDir, err := primary.root.Open(".")
	requireCheckpointOK(t, err)
	requireCheckpointOK(t, closedDir.Close())
	state.primary = &lockedVolume{root: primary.root, dir: closedDir}
	if err := state.publish(t.Context(), failed); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("publish with closed directory = %v, want directory sync failure", err)
	}
	if got := state.snapshot(); !reflect.DeepEqual(got, verified) {
		t.Fatalf("directory sync failure exposed a new outcome: %+v", got)
	}

	state.primary = primary
	requireCheckpointOK(t, state.publish(t.Context(), failed))
	reloaded, err := loadBackupSchedule(primary)
	requireCheckpointOK(t, err)
	if got := reloaded.snapshot(); !reflect.DeepEqual(got, failed) {
		t.Fatalf("retry did not preserve both outcomes: %+v", got)
	}
}
