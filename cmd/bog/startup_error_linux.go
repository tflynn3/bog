package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"

	"bog/internal/wal"
)

// startupStorageError marks the storage-open boundary before HTTP listens.
type startupStorageError struct {
	dir string
	err error
}

func (e *startupStorageError) Error() string {
	return fmt.Sprintf("open data directory %q: %v", e.dir, e.err)
}

func (e *startupStorageError) Unwrap() error { return e.err }

func reportRunError(out io.Writer, err error, asJSON bool) error {
	if errors.Is(err, errStorageCheckReported) {
		return nil
	}
	if asJSON {
		var startup *startupStorageError
		var failure *wal.StorageCheckError
		if errors.As(err, &startup) && errors.As(startup, &failure) {
			return json.NewEncoder(out).Encode(storageCheckResult{
				DataDir:   startup.dir,
				Status:    "failed",
				Reason:    failure.Reason,
				Operation: failure.Operation,
				NextStep:  failure.NextStep,
			})
		}
	}
	message := err.Error()
	var refusal *multiVolumeRefusal
	if errors.As(err, &refusal) {
		message = strings.Replace(message, refusal.Error(), fmt.Sprintf("%s is unavailable for multi-volume database at %q", refusal.operation, refusal.path), 1)
	}
	return log.New(out, "", log.LstdFlags).Output(1, message)
}
