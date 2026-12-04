package wal

import (
	"errors"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// A grouped WAL writer can reuse a retired selector's inode after a durable
// exchange. Runtime views pin the WAL and copy the selected bounds. The
// detached inode's private name is ignored by recovery and owned under ioMu.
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
	info, err := f.Stat()
	private := err == nil && info.Mode() == 0600
	if err == nil && !private {
		err = f.Chmod(0600)
	}
	if err == nil {
		err = writeAll(f, data)
	}
	// Retained authorities vary in length, including on replacement or
	// when transitioning from an ordinary marker to a retained selector.
	if err == nil && info.Size() > int64(len(data)) {
		err = f.Truncate(int64(len(data)))
	}
	if err != nil {
		return "", nil, false, errors.Join(err, f.Close(), l.removeStage(name))
	}
	return name, f, private, nil
}

func syncFileData(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return &os.PathError{Op: "fdatasync", Path: f.Name(), Err: err}
		}
		return nil
	}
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
