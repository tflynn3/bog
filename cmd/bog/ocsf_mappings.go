package main

import (
	"errors"
	"io"
	"os"
	"syscall"

	"bog/internal/ingest"
)

func loadOCSFMappings(path string) (*ingest.EventProjector, error) {
	data, err := readOCSFMappings(path)
	if err != nil {
		return nil, err
	}
	return ingest.CompileEventMappings(data)
}

func readOCSFMappings(path string) (_ []byte, err error) {
	// Nonblocking open lets configuration reject a FIFO without waiting for a
	// writer. Operators can use ordinary files or symlinks to them.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("expected a regular mappings file")
	}
	data, err := io.ReadAll(io.LimitReader(file, ingest.MaxMappingBytes+1))
	if err != nil {
		return nil, err
	}
	return data, nil
}
