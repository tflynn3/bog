package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/readiness"
)

const residentMemoryBudget = 256 << 20

type databaseStatus struct {
	Health                      string  `json:"health"`
	WriteStatus                 string  `json:"write_status"`
	FilesystemAvailableBytes    *uint64 `json:"filesystem_available_bytes"`
	DataDirectoryAllocatedBytes *uint64 `json:"data_directory_allocated_bytes"`
	ResidentMemoryBytes         *uint64 `json:"resident_memory_bytes"`
	ResidentMemoryBudgetBytes   uint64  `json:"resident_memory_budget_bytes"`
}

func withDatabaseStatus(ctx context.Context, api http.Handler, snapshot func() (readiness.Snapshot, error), allocated func(context.Context) (uint64, error), rss func() (uint64, error)) http.Handler {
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
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/statusz" {
			api.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		// Stop traversal on client disconnect or when HTTP drain begins.
		requestCtx, cancel := context.WithCancel(r.Context())
		stop := context.AfterFunc(ctx, cancel)
		defer stop()
		defer cancel()
		if ctx.Err() != nil || requestCtx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		status := databaseStatus{
			Health: "online", WriteStatus: "not_ready", ResidentMemoryBudgetBytes: residentMemoryBudget,
			DataDirectoryAllocatedBytes: readAllocation(requestCtx),
		}
		if requestCtx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		current, err := snapshot()
		if err != nil {
			log.Printf("measure filesystem availability: %v", err)
		}
		status.FilesystemAvailableBytes = current.AvailableBytes
		switch {
		case current.DiskFull:
			status.WriteStatus = "disk_full"
		case current.Ready:
			status.WriteStatus = "ready"
		}
		n, err := rss()
		if err != nil {
			log.Printf("measure resident memory: %v", err)
		} else {
			status.ResidentMemoryBytes = new(n)
		}
		writeStatusJSON(w, status)
	})
}

func writeStatusJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		panic(http.ErrAbortHandler)
	}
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
		if err != nil || kib == 0 || kib > math.MaxUint64/1024 {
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

type allocationScan struct {
	bytes uint64
	links map[inode]struct{}
}

// dataDirectoryAllocation traverses the pinned directory using independent
// directory opens. Each child is inspected without following symlinks, even
// if an entry changes type during the scan.
func dataDirectoryAllocation(ctx context.Context, dir *os.File) (uint64, error) {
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
	scan := allocationScan{links: make(map[inode]struct{})}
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
	if !isDir && stat.Nlink > 1 {
		key := inode{uint64(stat.Dev), stat.Ino}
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
		if readErr != nil {
			return readErr
		}
	}
}

type checkpointCompressionStatus struct {
	checkpointStatus
	UncompressedBytes *uint64 `json:"uncompressed_bytes,omitempty"`
	StoredBytes       *uint64 `json:"stored_bytes,omitempty"`
}

func (s *retained) checkpointStatusWithCompression(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	status, err := s.checkpointCompression(r.Context())
	if err != nil && r.Context().Err() == nil {
		log.Printf("measure checkpoint compression: %v", err)
	}
	writeStatusJSON(w, status)
}

func (s *retained) checkpointCompression(ctx context.Context) (status checkpointCompressionStatus, err error) {
	s.mu.Lock()
	current := s.current
	status.checkpointStatus = checkpointStatus{
		Rows: current.Boundary.NextOrdinal, DictionaryRows: current.DictionaryRows,
		OrdinaryWALRetired: s.ordinaryWALRetired,
	}
	if status.Rows == 0 {
		s.mu.Unlock()
		status.UncompressedBytes, status.StoredBytes = new(uint64), new(uint64)
		return status, nil
	}

	// Open the selected immutable manifest before publication can retire it.
	// The descriptor keeps the bytes readable through concurrent reclamation.
	f, err := s.wal.ReadArtifact(s.manifest)
	s.mu.Unlock()
	if err != nil {
		return status, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, manifestLimit+1))
	if err := errors.Join(err, f.Close(), ctx.Err()); err != nil {
		return status, err
	}
	manifest, id, err := checkpoint.DecodeManifest(raw)
	if err != nil {
		return status, err
	}
	if id != current.ID {
		return status, errors.New("checkpoint manifest differs from selected generation")
	}
	// DecodedSize is absent for raw blocks, whose stored size is also their
	// uncompressed size. The manifest bounds the number and size of blocks.
	var uncompressed, stored uint64
	for _, segment := range manifest.Segments {
		stored += uint64(segment.Size)
		if segment.DecodedSize != 0 {
			uncompressed += uint64(segment.DecodedSize)
		} else {
			uncompressed += uint64(segment.Size)
		}
	}
	status.UncompressedBytes, status.StoredBytes = new(uncompressed), new(stored)
	return status, nil
}
