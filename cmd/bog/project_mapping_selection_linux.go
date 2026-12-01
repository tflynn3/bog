package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/wal"
)

const mappingSelectionMagic = "BOGMAP01"
const mappingSelectionLimit = len(mappingSelectionMagic) + sha256.Size + ingest.MaxMappingBytes

type projectMappingLoader func([]string) (map[string]*ingest.EventProjector, error)

// Check the writable root first. A project that applied rules before first
// expansion inherits its original selection until it applies rules on the pair.
func (s *projectStorage) loadMappingSelections(ids []string, load projectMappingLoader) (map[string]*ingest.EventProjector, map[string]httpapi.MappingCandidate, error) {
	selected := make(map[string]httpapi.MappingCandidate)
	var defaults []string
	for _, id := range ids {
		var candidate httpapi.MappingCandidate
		var err error
		if s.additional != nil {
			candidate, err = readMappingSelection(s.additional, id)
		}
		if err == nil && candidate.Projector == nil {
			candidate, err = readMappingSelection(s.primary, id)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("project %q: recover OCSF mapping selection: %w", id, err)
		}
		if candidate.Projector == nil {
			defaults = append(defaults, id)
		} else {
			selected[id] = candidate
		}
	}
	fallback, err := load(defaults)
	if err != nil {
		return nil, nil, err
	}
	projectors := make(map[string]*ingest.EventProjector, len(ids))
	for _, id := range defaults {
		projectors[id] = fallback[id]
	}
	for id, candidate := range selected {
		projectors[id] = candidate.Projector
	}
	return projectors, selected, nil
}

func projectMappingName(id string) string  { return "bog.mapping-" + id }
func projectMappingStage(id string) string { return "." + projectMappingName(id) + ".tmp" }

func readMappingSelection(v *lockedVolume, id string) (_ httpapi.MappingCandidate, err error) {
	if err := removeMappingStage(v.root, id); err != nil {
		return httpapi.MappingCandidate{}, err
	}
	f, err := v.root.OpenFile(projectMappingName(id), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return httpapi.MappingCandidate{}, nil
	}
	if err != nil {
		return httpapi.MappingCandidate{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return httpapi.MappingCandidate{}, err
	}
	if err := validateMembershipInfo(info); err != nil || !privateFile(info.Mode()) {
		return httpapi.MappingCandidate{}, errors.New("unsafe OCSF mapping selection file")
	}
	record, err := io.ReadAll(io.LimitReader(f, int64(mappingSelectionLimit)+1))
	if err != nil {
		return httpapi.MappingCandidate{}, err
	}
	data, ok := bytes.CutPrefix(record, []byte(mappingSelectionMagic))
	if !ok || len(data) < sha256.Size || len(record) > mappingSelectionLimit || int64(len(record)) != info.Size() {
		return httpapi.MappingCandidate{}, errors.New("invalid OCSF mapping selection")
	}
	body := data[sha256.Size:]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], data[:sha256.Size]) {
		return httpapi.MappingCandidate{}, errors.New("OCSF mapping selection checksum mismatch")
	}
	projector, err := ingest.CompileEventMappings(body)
	if err != nil {
		return httpapi.MappingCandidate{}, errors.New("invalid selected OCSF mappings")
	}
	// Resolve a publication interrupted after rename but before directory sync.
	if err := v.dir.Sync(); err != nil {
		return httpapi.MappingCandidate{}, err
	}
	return httpapi.MappingCandidate{JSON: body, Projector: projector}, nil
}

func stageMappingSelection(root *os.Root, id string, data []byte) error {
	sum := sha256.Sum256(data)
	record := make([]byte, 0, len(mappingSelectionMagic)+len(sum)+len(data))
	record = append(record, mappingSelectionMagic...)
	record = append(record, sum[:]...)
	record = append(record, data...)
	return writeMembershipFile(root, projectMappingStage(id), record)
}

func publishMappingSelection(v *lockedVolume, id string) error {
	if err := v.root.Rename(projectMappingStage(id), projectMappingName(id)); err != nil {
		return errors.Join(wal.ErrUncertain, err)
	}
	if err := v.dir.Sync(); err != nil {
		return errors.Join(wal.ErrUncertain, err)
	}
	return nil
}

func removeMappingStage(root *os.Root, id string) error {
	name := projectMappingStage(id)
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateMembershipInfo(info); err != nil {
		return err
	}
	return root.Remove(name)
}
