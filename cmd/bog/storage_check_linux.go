package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"bog/internal/wal"
)

var errStorageCheckReported = errors.New("storage check failure reported on stdout")

type storageCheckResult struct {
	DataDir   string `json:"data_dir"`
	Status    string `json:"status"`
	Reason    string `json:"reason,omitempty"`
	Operation string `json:"operation,omitempty"`
	NextStep  string `json:"next_step,omitempty"`
}

func runStorageCheck(out io.Writer, dir string, asJSON bool) error {
	checkErr := wal.CheckStorage(dir)
	if !asJSON {
		if checkErr != nil {
			return checkErr
		}
		const passed = "storage check passed: directory lock, file sync, data directory sync, parent directory sync, atomic replace, renameat2(RENAME_NOREPLACE)"
		if _, err := fmt.Fprintln(out, passed); err != nil {
			return fmt.Errorf("report storage check for %q: %w", dir, err)
		}
		return nil
	}

	result := storageCheckResult{DataDir: dir, Status: "passed"}
	if checkErr != nil {
		result.Status = "failed"
		result.Reason = "storage_check_failed"
		result.Operation = "check_storage"
		result.NextStep = "Check the data filesystem and retry."
		var failure *wal.StorageCheckError
		if errors.As(checkErr, &failure) {
			result.Reason = failure.Reason
			result.Operation = failure.Operation
			result.NextStep = failure.NextStep
		}
	}
	if err := json.NewEncoder(out).Encode(result); err != nil {
		return fmt.Errorf("report storage check for %q: %w", dir, err)
	}
	if checkErr != nil {
		return errStorageCheckReported
	}
	return nil
}
