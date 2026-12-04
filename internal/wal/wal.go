package wal

import (
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

const magic = "BOGWAL01"

var table = crc32.MakeTable(crc32.Castagnoli)
var ErrUncertain = errors.New("WAL rollback uncertain")

type file interface {
	io.Reader
	io.Writer
	io.Seeker
	Sync() error
	Truncate(int64) error
	Close() error
}
type Log struct {
	projector *ingest.EventProjector
	ioMu      sync.Mutex // group disk commit and retained replacement
	authority Authority  // writes under ioMu and mu
	suffix    hash.Cloner
	frames    []Frame // immutable through each capture
	bounds    frameBounds

	appendSelector appendSelector // protected by ioMu

	mu         sync.Mutex
	cond       *sync.Cond
	queue      []*appendRequest
	preparing  int
	receiving  int // admitted HTTP requests still reading or validating their body
	replacing  bool
	groupWake  chan struct{}
	appendPeak int
	committing int
	bulkCommit bool
	lastGroup  time.Time
	lastBulk   time.Time // last successful commit of a bulk group
	running    bool
	f          file
	extent     appendExtent // protected by ioMu
	s          *store.Store
	offset     int64
	committed  captureBoundary // protected by mu after recovery
	captures   *captureFile
	recentRows *recentFrameCache
	live       map[*LiveSubscription]struct{}
	poisoned   error
	closed     bool
	closeDone  bool
	closeErr   error

	root              *os.Root
	dir               *os.File
	syncDir           func() error
	serialForRawReads atomic.Bool
	lastRawQuery      atomic.Int64 // monotonic raw query activity
	lastOutcome       atomic.Pointer[CommitOutcome]
	lastDiagnostic    time.Time
	diagnosticDrops   atomic.Uint64
	diagnostics       *diagnosticDispatcher
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return io.ErrShortWrite
		}
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
func (l *Log) initCond() {
	if l.cond == nil {
		l.cond = sync.NewCond(&l.mu)
	}
}

func (l *Log) Close() error {
	l.mu.Lock()
	l.initCond()
	if l.closed {
		for !l.closeDone {
			l.cond.Wait()
		}
		err := l.closeErr
		l.mu.Unlock()
		return err
	}
	l.closed = true
	l.wakeGroup()
	l.closeLive(io.EOF)
	l.cond.Broadcast()
	for l.running || l.preparing != 0 || l.replacing {
		l.cond.Wait()
	}
	if l.recentRows != nil {
		for i := range l.recentRows.slots {
			l.recentRows.slots[i].Store(nil)
		}
	}
	l.mu.Unlock()

	l.ioMu.Lock()
	err := l.closeFiles()
	if l.dir != nil {
		err = errors.Join(err, syscall.Flock(int(l.dir.Fd()), syscall.LOCK_UN), l.dir.Close())
	}
	if l.root != nil {
		err = errors.Join(err, l.root.Close())
	}
	l.ioMu.Unlock()
	l.mu.Lock()
	l.closeErr = err
	l.closeDone = true
	l.cond.Broadcast()
	l.mu.Unlock()
	return err
}

// closeFiles releases the WAL descriptors before the directory owner lock.
func (l *Log) closeFiles() error {
	var err error
	if l.appendSelector.spare != "" {
		err = l.removeStage(l.appendSelector.spare)
	}
	if l.f != nil {
		if f, ok := l.f.(*os.File); ok {
			err = errors.Join(err, syscall.Flock(int(f.Fd()), syscall.LOCK_UN))
		}
		err = errors.Join(err, l.f.Close())
	}
	if l.captures != nil {
		err = errors.Join(err, l.captures.release())
	}
	return err
}
