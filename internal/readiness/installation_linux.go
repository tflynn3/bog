package readiness

import (
	"os"
	"syscall"
	"time"

	"bog/internal/wal"
)

// FilesystemObservation holds one filesystem reading that can be reused
// for all WAL owners on that filesystem.
type FilesystemObservation struct {
	sample         sample
	availableBytes *uint64
}

// ObserveFilesystem measures headroom and available bytes on a pinned
// directory. The caller keeps the directory open while serving requests.
func ObserveFilesystem(dir *os.File) (FilesystemObservation, error) {
	return observeFilesystem(func(fs *syscall.Statfs_t) error { return statOpenDirectory(dir, fs) })
}

// AvailableBytes reports allocatable filesystem bytes, or nil if the
// measurement failed.
func (fs FilesystemObservation) AvailableBytes() *uint64 { return fs.availableBytes }

// ProjectSnapshot evaluates one owner's current write readiness with a
// shared filesystem observation. The live WAL supplies the terminal outcome
// in worker order and keeps an uncertain owner fenced.
func (fs FilesystemObservation) ProjectSnapshot(commit wal.CommitOutcome, eventIndexReady bool) Snapshot {
	m := monitor{outcome: readinessOutcome(commit)}
	current := m.snapshot(time.Now(), &fs.sample, !eventIndexReady)
	return fs.snapshot(current, !eventIndexReady)
}
