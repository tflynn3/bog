package store

import "errors"

// ErrArchiveUnavailable identifies a failed read of required archived data.
var ErrArchiveUnavailable = errors.New("archive unavailable")
