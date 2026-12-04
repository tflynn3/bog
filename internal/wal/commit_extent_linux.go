package wal

import (
	"context"
	"os"
	"runtime/trace"
	"syscall"
)

// Preallocate in small increments for consecutive bulk groups. KEEP_SIZE
// leaves the WAL's recoverable length and write offset unchanged. Only the
// ordinary write, sync and selector path can commit any of these bytes.
const (
	appendExtentBytes = 8 << 20
	fallocateKeepSize = 1
	minExtentGroup    = 1 << 20
)

type appendExtent struct {
	file        *os.File
	end         int64
	unsupported bool
}

func (l *Log) reserveAppendExtent(group []*appendRequest, refill bool) {
	disk, ok := l.f.(*os.File)
	if !ok || l.root == nil || l.s != nil || !refill && len(group) < 4 ||
		len(group) > MaxLiveFrames-len(l.frames) {
		return
	}
	end := l.offset
	for _, req := range group {
		end += req.frame.End
	}
	// Leave small commits to delayed allocation. Refill writes already
	// know that more data is expected, so they can reserve blocks before
	// the first prefix dirties the extent.
	minBytes := int64(minExtentGroup)
	if refill {
		minBytes = minRefillWriteBytes
	}
	if end-l.offset < minBytes || end > MaxTailBytes {
		return
	}
	if l.extent.file != disk {
		l.extent = appendExtent{file: disk}
	}
	if l.extent.unsupported || end <= l.extent.end {
		return
	}
	start := max(l.offset, l.extent.end)
	limit := min(int64(MaxTailBytes), start+appendExtentBytes)
	defer trace.StartRegion(context.Background(), "wal.reserve-extent").End()
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(int(disk.Fd()), &fs); err != nil {
		trace.Log(context.Background(), "wal.reserve-extent", err.Error())
		return
	}
	// Leave space for selector and checkpoint staging. The ordinary path
	// remains available when allocating a whole additional extent is tight.
	if fs.Frsize <= 0 || fs.Bavail < uint64(MaxTailBytes)/uint64(fs.Frsize) {
		return
	}
	for {
		switch err := syscall.Fallocate(int(disk.Fd()), fallocateKeepSize, start, limit-start); err {
		case nil:
			l.extent.end = limit
		case syscall.EINTR:
			continue
		default:
			// Extent reservation is optional. The exact-size write still
			// decides admission, including when the speculative request
			// was too large for the remaining free space.
			l.extent.unsupported = true
			trace.Log(context.Background(), "wal.reserve-extent", err.Error())
		}
		return
	}
}
