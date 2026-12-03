package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"strconv"
	"strings"
	"syscall"

	"bog/internal/httpapi"
	"bog/internal/readiness"
)

const residentMemoryBudget = 256 << 20
const standaloneResidentMemoryBudget = 64 << 20

func newBrowserStatusProvider(ctx context.Context, snapshot func() (readiness.Snapshot, error), allocated func(context.Context) (uint64, error), rss func() (uint64, error), checkpoint func() checkpointStatus) httpapi.BrowserStatusProvider {
	return browserStatusProvider(ctx, snapshot, allocated, rss, checkpoint, "")
}

func browserStatusProvider(ctx context.Context, snapshot func() (readiness.Snapshot, error), allocated func(context.Context) (uint64, error), rss func() (uint64, error), checkpoint func() checkpointStatus, activePath string) httpapi.BrowserStatusProvider {
	scan := make(chan struct{}, 1)
	readAllocation := func(ctx context.Context) *uint64 {
		select {
		case scan <- struct{}{}:
			defer func() { <-scan }()
		default:
			// An overlapping scan leaves this field unavailable on this reload.
			return nil
		}
		n, err := allocated(ctx)
		if err == nil {
			return new(n)
		}
		if ctx.Err() == nil {
			log.Printf("measure data directory allocation: %v", err)
		}
		return nil
	}
	return func(request context.Context) (httpapi.BrowserStatus, error) {
		// Stop traversal on client disconnect or when HTTP drain begins.
		requestCtx, cancel := context.WithCancel(request)
		stop := context.AfterFunc(ctx, cancel)
		defer cancel()
		defer stop()
		if err := ctx.Err(); err != nil {
			return httpapi.BrowserStatus{}, err
		}
		if err := requestCtx.Err(); err != nil {
			return httpapi.BrowserStatus{}, err
		}
		status := httpapi.DatabaseStatus{
			Health: "online", WriteStatus: httpapi.WriteNotReady, ResidentMemoryBudgetBytes: standaloneResidentMemoryBudget,
			EventSearchStatus: httpapi.EventSearchReady, DataDirectoryAllocatedBytes: readAllocation(requestCtx),
			ActiveWriteDirectory: activePath,
		}
		if err := requestCtx.Err(); err != nil {
			return httpapi.BrowserStatus{}, err
		}
		current, err := snapshot()
		if err != nil {
			log.Printf("measure filesystem availability: %v", err)
		}
		status.FilesystemAvailableBytes = current.AvailableBytes
		if current.EventIndexRecovering {
			status.EventSearchStatus = httpapi.EventSearchRecovering
		}
		switch {
		case current.DiskFull:
			status.WriteStatus = httpapi.WriteDiskFull
		case current.Ready:
			status.WriteStatus = httpapi.WriteReady
		}
		n, err := rss()
		if err != nil {
			log.Printf("measure resident memory: %v", err)
		} else {
			status.ResidentMemoryBytes = new(n)
		}
		selected := checkpoint()
		if err := requestCtx.Err(); err != nil {
			return httpapi.BrowserStatus{}, err
		}
		return httpapi.BrowserStatus{
			Database: status, CheckpointDecodedBytes: selected.DecodedBytes, CheckpointStoredBytes: selected.StoredBytes,
		}, nil
	}
}

func (s *servingStorage) allocatedBytes(ctx context.Context, probe *os.File) (uint64, error) {
	if s.original == nil {
		return dataDirectoryAllocation(ctx, probe)
	}
	// The additional filesystem can be mounted inside the original
	// directory. Count each pinned member once, even after a path move.
	originalID, err := allocationInode(s.original.dir)
	if err != nil {
		return 0, err
	}
	activeID, err := allocationInode(probe)
	if err != nil {
		return 0, err
	}
	active, err := directoryAllocationExcept(ctx, probe, originalID)
	if err != nil {
		return 0, err
	}
	original, err := directoryAllocationExcept(ctx, s.original.dir, activeID)
	if err != nil {
		return 0, err
	}
	if active > math.MaxUint64-original {
		return 0, errors.New("combined directory allocation overflow")
	}
	return active + original, nil
}

func processRSS() (uint64, error) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, err
	}
	bytes, err := readVmRSS(f)
	return bytes, errors.Join(err, f.Close())
}

func readVmRSS(r io.Reader) (uint64, error) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		value, found := strings.CutPrefix(scanner.Text(), "VmRSS:")
		if !found {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0, errors.New("invalid VmRSS value")
		}
		kib, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil || kib > math.MaxUint64/1024 {
			return 0, errors.New("invalid VmRSS value")
		}
		return kib * 1024, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, errors.New("VmRSS missing from process status")
}

const (
	allocatedBlockBytes = 512      // Linux stat st_blocks units, independent of statfs.
	openPath            = 0x200000 // Linux O_PATH (missing from package syscall).
)

type inode struct {
	device uint64
	number uint64
}

func allocationInode(dir *os.File) (inode, error) {
	info, err := dir.Stat()
	if err != nil {
		return inode{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return inode{}, errors.New("directory inode unavailable")
	}
	return inode{uint64(stat.Dev), stat.Ino}, nil
}

type allocationScan struct {
	bytes uint64
	links map[inode]struct{}
	skip  inode
}

// dataDirectoryAllocation traverses the pinned directory using independent
// directory opens. Each child is inspected without following symlinks, even
// if an entry changes type during the scan.
func dataDirectoryAllocation(ctx context.Context, dir *os.File) (uint64, error) {
	return directoryAllocationExcept(ctx, dir, inode{})
}

func directoryAllocationExcept(ctx context.Context, dir *os.File, skip inode) (uint64, error) {
	return retryDirectoryAllocation(ctx, func(ctx context.Context) (uint64, error) {
		return scanDirectoryAllocation(ctx, dir, skip)
	})
}

func retryDirectoryAllocation(ctx context.Context, scan func(context.Context) (uint64, error)) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := scan(ctx)
	if !missingAllocationEntry(err) {
		return n, err
	}
	// Publication and reclamation can remove a name after enumeration.
	// Start again with fresh descriptors and counters.
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return scan(ctx)
}

// A traversal can report both a vanished entry and a cleanup failure.
// Retry only when every cause is ENOENT.
func missingAllocationEntry(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if !missingAllocationEntry(cause) {
				return false
			}
		}
		return true
	}
	if cause := errors.Unwrap(err); cause != nil {
		return missingAllocationEntry(cause)
	}
	return errors.Is(err, syscall.ENOENT)
}

func scanDirectoryAllocation(ctx context.Context, dir *os.File, skip inode) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	conn, err := dir.SyscallConn()
	if err != nil {
		return 0, err
	}
	var fd int
	var openErr error
	if err := conn.Control(func(anchor uintptr) {
		fd, openErr = syscall.Openat(int(anchor), ".", openPath|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	}); err != nil {
		return 0, err
	}
	if openErr != nil {
		return 0, openErr
	}
	scan := allocationScan{links: make(map[inode]struct{}), skip: skip}
	if err := errors.Join(scan.count(ctx, fd), syscall.Close(fd)); err != nil {
		return 0, err
	}
	return scan.bytes, nil
}

func (s *allocationScan) count(ctx context.Context, fd int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return err
	}
	isDir := stat.Mode&syscall.S_IFMT == syscall.S_IFDIR
	key := inode{uint64(stat.Dev), stat.Ino}
	if isDir && key == s.skip {
		return nil
	}
	if !isDir && stat.Nlink > 1 {
		if _, seen := s.links[key]; seen {
			return nil
		}
		s.links[key] = struct{}{}
	}
	if stat.Blocks < 0 || uint64(stat.Blocks) > (math.MaxUint64-s.bytes)/allocatedBlockBytes {
		return errors.New("invalid allocated block count")
	}
	s.bytes += uint64(stat.Blocks) * allocatedBlockBytes
	if isDir {
		return s.countChildren(ctx, fd)
	}
	return nil
}

func (s *allocationScan) countChildren(ctx context.Context, fd int) (err error) {
	readFD, err := syscall.Openat(fd, ".", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(readFD), "data directory")
	defer func() { err = errors.Join(err, dir.Close()) }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, readErr := dir.Readdirnames(128)
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			child, err := syscall.Openat(readFD, name, openPath|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
			if err != nil {
				return fmt.Errorf("open directory entry %q: %w", name, err)
			}
			if err := errors.Join(s.count(ctx, child), syscall.Close(child)); err != nil {
				return fmt.Errorf("measure directory entry %q: %w", name, err)
			}
		}
		if readErr == io.EOF {
			return ctx.Err()
		}
	}
}
