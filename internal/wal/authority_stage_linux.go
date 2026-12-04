package wal

import (
	"errors"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// A bulk ordinary WAL writer can reuse the retired commit marker's inode
// after a durable exchange. Runtime views pin the WAL and copy its bounds.
// They never pin the moving bog.commit marker. The detached inode's private
// name is ignored by recovery. ioMu protects ownership of that name.
type appendSelector struct {
	spare       string
	unsupported bool
}

func (l *Log) prepareAppendSelector(data []byte, reuse bool) (string, *os.File, bool, error) {
	if !reuse || l.appendSelector.spare == "" {
		name, f, err := l.prepareStaged(markerStagePrefix, data)
		return name, f, false, err
	}
	name := l.appendSelector.spare
	l.appendSelector.spare = ""
	f, err := openRegular(l.dir, name, os.O_WRONLY)
	if err != nil {
		cleanupErr := l.removeStage(name)
		if errors.Is(err, os.ErrPermission) && cleanupErr == nil {
			// Older stores can have an owner-read-only commit marker.
			// Replacing it with a new stage remains supported.
			name, f, err := l.prepareStaged(markerStagePrefix, data)
			return name, f, false, err
		}
		return "", nil, false, errors.Join(err, cleanupErr)
	}
	// Both ordinary records have the same fixed size. Once the spare
	// has the final private mode, only its data needs another sync.
	info, err := f.Stat()
	dataOnly := err == nil && info.Mode() == 0600
	if err == nil && !dataOnly {
		err = f.Chmod(0600)
	}
	if err == nil {
		err = writeAll(f, data)
	}
	if err != nil {
		return "", nil, false, errors.Join(err, f.Close(), l.removeStage(name))
	}
	return name, f, dataOnly, nil
}

func exchangeAppendSelector(dir *os.File, stage, selected string) error {
	// Use ordinary rename on architectures without this optimization.
	var number uintptr
	switch runtime.GOARCH {
	case "amd64":
		number = 316
	case "arm64":
		number = 276
	default:
		return syscall.ENOSYS
	}
	from, err := syscall.BytePtrFromString(stage)
	if err != nil {
		return err
	}
	to, err := syscall.BytePtrFromString(selected)
	if err != nil {
		return err
	}
	const renameExchange = 2
	_, _, errno := syscall.Syscall6(number, dir.Fd(), uintptr(unsafe.Pointer(from)),
		dir.Fd(), uintptr(unsafe.Pointer(to)), renameExchange, 0)
	runtime.KeepAlive(dir)
	if errno != 0 {
		return &os.LinkError{Op: "exchange WAL selector", Old: stage, New: selected, Err: errno}
	}
	return nil
}
