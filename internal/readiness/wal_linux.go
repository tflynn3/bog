package readiness

import (
	"context"
	"errors"
	"math"
	"net/http"
	"os"
	"sync"
	"syscall"
	"time"

	"bog/internal/store"
	"bog/internal/wal"
)

// Appender is the WAL operation used by the ingest handler.
type Appender interface {
	Append([]byte, []store.Row) error
}

// NewHandler samples a directory path and adds an uncached GET /ready route.
// Use NewHandlerForDirectory when the WAL has already pinned its directory.
func NewHandler(ctx context.Context, dir string, log Appender, newAPI func(Appender) http.Handler) http.Handler {
	return newHandler(ctx, func(fs *syscall.Statfs_t) error { return syscall.Statfs(dir, fs) }, log, newAPI)
}

// NewHandlerForDirectory samples the filesystem of an already-open WAL
// directory and adds an uncached GET /ready route. The caller supplies an
// independently opened, unlocked handle to the pinned directory and owns its
// lifetime. In particular, use a fresh open relative to the pinned directory,
// since duplicating the WAL's locked descriptor would share its lock.
//
// Cancel ctx before closing dir. Cancellation stops subsequent samples and
// discards an in-flight result without waiting for the syscall. The probe
// holds a reference to dir's descriptor until the syscall returns.
// If log implements EventIndexReady, its installed index also gates writes.
func NewHandlerForDirectory(ctx context.Context, dir *os.File, log Appender, newAPI func(Appender) http.Handler) *DirectoryHandler {
	statfs := func(fs *syscall.Statfs_t) error { return statOpenDirectory(dir, fs) }
	h := newHandler(ctx, statfs, log, newAPI)
	if index, ok := log.(interface{ EventIndexReady() bool }); ok {
		h.eventIndexReady = index.EventIndexReady
	}
	return &DirectoryHandler{readyHandler: h, statfs: statfs}
}

// DirectoryHandler serves the API and exposes live write-readiness evidence
// for the pinned filesystem.
type DirectoryHandler struct {
	*readyHandler
	statfs func(*syscall.Statfs_t) error
}

// Snapshot describes write readiness, index recovery, and current available
// filesystem bytes. A nil AvailableBytes indicates a measurement failure.
type Snapshot struct {
	Ready                bool
	DiskFull             bool
	EventIndexRecovering bool
	AvailableBytes       *uint64
}

// Snapshot combines the WAL outcome and index state with a fresh filesystem probe.
// A durable commit cannot override this probe's headroom, and this probe does
// not replace the periodic evidence used by /ready.
func (h *DirectoryHandler) Snapshot() (Snapshot, error) {
	filesystem, err := observeFilesystem(h.statfs)
	recovering := h.eventIndexRecovering()
	current := h.snapshot(&filesystem.sample, recovering)
	return filesystem.snapshot(current, recovering), err
}

func observeFilesystem(statfs func(*syscall.Statfs_t) error) (FilesystemObservation, error) {
	at := time.Now()
	var fs syscall.Statfs_t
	err := statfs(&fs)
	var available *uint64
	if err == nil {
		var bytes uint64
		bytes, err = availableBytes(fs)
		if err == nil {
			available = new(bytes)
		}
	}
	return FilesystemObservation{
		sample:         sample{at: at, headroom: hasHeadroom(fs), failed: err != nil},
		availableBytes: available,
	}, err
}

func (fs FilesystemObservation) snapshot(current status, recovering bool) Snapshot {
	return Snapshot{
		Ready:                current.Ready,
		DiskFull:             fs.availableBytes != nil && *fs.availableBytes == 0 || current.Reason == "wal_rollback" && current.Category == "enospc",
		EventIndexRecovering: recovering,
		AvailableBytes:       fs.availableBytes,
	}
}

func availableBytes(fs syscall.Statfs_t) (uint64, error) {
	if fs.Frsize <= 0 || fs.Bavail > math.MaxUint64/uint64(fs.Frsize) {
		return 0, errors.New("invalid filesystem available bytes")
	}
	return fs.Bavail * uint64(fs.Frsize), nil
}

func newHandler(ctx context.Context, statfs func(*syscall.Statfs_t) error, log Appender, newAPI func(Appender) http.Handler) *readyHandler {
	m := start(ctx, sampleInterval, func() (bool, error) {
		var fs syscall.Statfs_t
		if err := statfs(&fs); err != nil {
			return false, err
		}
		return hasHeadroom(fs), nil
	})
	return handlerForMonitor(m, log, newAPI)
}

func handlerForMonitor(m *monitor, log Appender, newAPI func(Appender) http.Handler) *readyHandler {
	if logWithOutcome, ok := log.(interface{ LastCommitOutcome() wal.CommitOutcome }); ok {
		return &readyHandler{api: newAPI(log), monitor: m, latest: func() outcome {
			return readinessOutcome(logWithOutcome.LastCommitOutcome())
		}}
	}
	observed := &observedAppender{wal: log, monitor: m}
	var appender Appender = observed
	if validated, ok := log.(store.ValidatedBatchAppender); ok {
		appender = &observedValidatedAppender{observed, validated}
	}
	return &readyHandler{api: newAPI(appender), monitor: m}
}

func statOpenDirectory(dir *os.File, fs *syscall.Statfs_t) error {
	conn, err := dir.SyscallConn()
	if err != nil {
		return err
	}
	var statErr error
	if err := conn.Control(func(fd uintptr) { statErr = syscall.Fstatfs(int(fd), fs) }); err != nil {
		return err
	}
	return statErr
}

func hasHeadroom(fs syscall.Statfs_t) bool {
	// A write may allocate both a WAL block and a temporary commit marker.
	// Use blocks available to unprivileged processes. Filesystems with no
	// reported inode count (such as some network filesystems) omit that check.
	return fs.Bavail >= 2 && (fs.Files == 0 || fs.Ffree > 0)
}

type observedAppender struct {
	mu      sync.Mutex
	wal     Appender
	monitor *monitor
}

func (a *observedAppender) Append(payload []byte, rows []store.Row) error {
	// Without a WAL outcome snapshot, caller returns can arrive out of commit
	// order. Serialize appends through observation to preserve that order.
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.observe(a.wal.Append(payload, rows))
}

type observedValidatedAppender struct {
	*observedAppender
	validated store.ValidatedBatchAppender
}

func (a *observedValidatedAppender) AppendValidatedContext(ctx context.Context, batch store.ValidatedBatch) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.observe(a.validated.AppendValidatedContext(ctx, batch))
}

func (a *observedAppender) observe(err error) error {
	result := outcome{at: time.Now()}
	switch {
	case err == nil:
		result.state = durable
	case errors.Is(err, wal.ErrUncertain):
		result.state = uncertain
	case errors.Is(err, os.ErrClosed):
		return err
	default:
		result.state = rolledBack
	}
	if err != nil {
		switch {
		case errors.Is(err, syscall.ENOSPC):
			result.cause = "enospc"
		case errors.Is(err, syscall.EIO):
			result.cause = "eio"
		default:
			result.cause = "other"
		}
	}
	a.monitor.observe(result)
	return err
}

func readinessOutcome(snapshot wal.CommitOutcome) outcome {
	result := outcome{at: snapshot.At}
	switch snapshot.State {
	case wal.CommitDurable:
		result.state = durable
		return result
	case wal.CommitRolledBack:
		result.state = rolledBack
	case wal.CommitUncertain:
		result.state = uncertain
	default:
		return outcome{}
	}
	switch snapshot.Category {
	case "enospc", "eio", "other":
		result.cause = snapshot.Category
	default:
		result.cause = "other"
	}
	return result
}
