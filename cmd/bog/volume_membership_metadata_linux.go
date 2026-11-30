package main

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"syscall"
)

const membershipChunkBytes = 180 // Encodes to 240 characters below the filename limit.

// Some filesystems can still allocate directory entries when their data
// blocks are exhausted. Store A's pending record in those entries so that
// even a missing sidecar and zero free blocks permit registration on tmpfs.
func writeDirectoryMembership(root *os.Root, data []byte) (err error) {
	if err := root.Mkdir(volumeMembershipStage, 0700); err != nil {
		return err
	}
	stage, err := root.OpenRoot(volumeMembershipStage)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, stage.Close()) }()
	i := 0
	for chunk := range slices.Chunk(data, membershipChunkBytes) {
		name := membershipChunkPrefix(i) + base64.RawURLEncoding.EncodeToString(chunk)
		if err := writeMembershipFile(stage, name, nil); err != nil {
			return err
		}
		i++
	}
	dir, err := stage.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func readDirectoryMembership(dir *os.File, info os.FileInfo) ([]byte, error) {
	if err := validateMembershipDirectory(info); err != nil {
		return nil, err
	}
	const maxChunks = (maxMembershipBytes + membershipChunkBytes - 1) / membershipChunkBytes
	entries, err := dir.ReadDir(maxChunks + 1)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if len(entries) == 0 || len(entries) > maxChunks {
		return nil, errors.New("invalid volume membership directory size")
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	var data []byte
	for i, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		if err := validateMembershipInfo(info); err != nil {
			return nil, err
		}
		encoded, ok := strings.CutPrefix(entry.Name(), membershipChunkPrefix(i))
		chunk, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
		if !ok || err != nil || info.Size() != 0 || len(chunk) == 0 || len(chunk) > membershipChunkBytes ||
			(i+1 < len(entries) && len(chunk) != membershipChunkBytes) {
			return nil, errors.New("invalid volume membership directory entry")
		}
		data = append(data, chunk...)
	}
	return data, nil
}

func validateMembershipDirectory(info os.FileInfo) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return errors.New("unsafe volume membership directory")
	}
	return nil
}

func membershipChunkPrefix(i int) string { return fmt.Sprintf("%03d-", i) }
