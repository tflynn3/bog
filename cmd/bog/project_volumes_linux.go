//go:build linux

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/ingest"
)

const (
	projectVolumeCatalog = "bog.project-volumes"
	projectVolumeStage   = ".bog-project-volumes.tmp"
)

type registeredProject struct {
	ID         string         `json:"id"`
	Original   volumeIdentity `json:"original"`
	Additional volumeIdentity `json:"additional"`
	Cutoff     uint64         `json:"original_next_ordinal"`
}

func projectVolumeKey(ids []string) string {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	return strings.Join(sorted, ",")
}

func openProjectVolumes(ctx context.Context, primary, extra string, ids []string, projectors map[string]*ingest.EventProjector) (*projectStorage, error) {
	return openProjectVolumesWithMappings(ctx, primary, extra, ids, func([]string) (map[string]*ingest.EventProjector, error) {
		return projectors, nil
	})
}

func openProjectVolumesWithMappings(ctx context.Context, primary, extra string, ids []string, load projectMappingLoader) (_ *projectStorage, err error) {
	return openProjectVolumesPreflight(ctx, primary, extra, ids, load, nil)
}

type projectPreflight func(*projectStorage, map[string]*ingest.EventProjector) error

func openProjectVolumesPreflight(ctx context.Context, primary, extra string, ids []string, load projectMappingLoader, preflight projectPreflight) (_ *projectStorage, err error) {
	path, err := canonicalVolumePath(primary)
	if err != nil {
		return nil, err
	}
	a, err := lockVolume(path)
	if err != nil {
		return nil, fmt.Errorf("lock shared data directory: %w", err)
	}
	s := &projectStorage{primary: a, fatal: make(chan error, 2*len(ids)+1)}
	defer func() {
		if err != nil {
			err = errors.Join(err, boundedShutdown(s.close))
		}
	}()
	if err := checkProjectRestore(a.root); err != nil {
		return nil, err
	}
	for _, name := range []string{"bog.wal", "bog.commit", "bog.authority", ordinaryManifest, "bog.backup", "bog.wal.tail"} {
		if _, err := a.root.Lstat(name); err == nil {
			return nil, errors.New("shared data directory contains standalone storage")
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}

	if extra == "" {
		if err := requireUnregisteredProjectRoot(a.root); err != nil {
			return nil, err
		}
		projectors, selected, err := s.loadMappingSelections(ids, load)
		if err != nil {
			return nil, err
		}
		if preflight != nil {
			if err := preflight(s, projectors); err != nil {
				return nil, err
			}
		}
		if err := s.finishMappingInspection(ids); err != nil {
			return nil, err
		}
		if err := a.owner.SyncParent(); err != nil {
			return nil, err
		}
		if err := s.openSingleProjects(ctx, ids, projectors); err != nil {
			return nil, err
		}
		s.initMappingBuilds(ctx, ids, selected)
		return s, nil
	}

	extra, err = canonicalVolumePath(extra)
	if err != nil {
		return nil, err
	}
	if !separateProjectVolumes(path, extra) {
		return nil, errors.New("shared data directories must be distinct and must not contain one another")
	}
	b, err := lockVolume(extra)
	if err != nil {
		return nil, fmt.Errorf("lock additional shared data directory: %w", err)
	}
	s.additional = b
	key := projectVolumeKey(ids)
	projectors, selected, err := s.loadMappingSelections(ids, load)
	if err != nil {
		return nil, err
	}
	if preflight != nil {
		if err := preflight(s, projectors); err != nil {
			return nil, err
		}
	}
	if err := s.finishMappingInspection(ids); err != nil {
		return nil, err
	}
	if err := a.owner.SyncParent(); err != nil {
		return nil, err
	}
	membership, err := prepareVolumePair(a, b, key)
	if err != nil {
		return nil, err
	}
	if err := s.openPairedProjects(ctx, ids, projectors, key, membership); err != nil {
		return nil, err
	}
	s.initMappingBuilds(ctx, ids, selected)
	return s, errors.Join(a.checkPath(), b.checkPath())
}

func separateProjectVolumes(a, b string) bool {
	return a != b && !strings.HasPrefix(a, strings.TrimRight(b, "/")+"/") &&
		!strings.HasPrefix(b, strings.TrimRight(a, "/")+"/")
}

func requireUnregisteredProjectRoot(root *os.Root) error {
	m, err := readMembership(root)
	if err != nil {
		return err
	}
	if m != nil {
		return errors.New("multi-volume shared database requires both registered data directories")
	}
	for _, name := range []string{volumeMembershipStage, projectVolumeCatalog, projectVolumeStage} {
		if _, err := root.Lstat(name); err == nil {
			return errors.New("incomplete volume membership; supply both data directories to retry")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (s *projectStorage) openSingleProjects(ctx context.Context, ids []string, projectors map[string]*ingest.EventProjector) (err error) {
	ns, err := openPrivateProjectDirectory(s.primary.dir, projectDirectory, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, ns.Close()) }()
	budget := projectStorageBudget(len(ids), false)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		v, err := lockProjectVolume(s.primary, ns, id, true)
		if err != nil {
			return fmt.Errorf("open project %q: %w", id, err)
		}
		if err := recoverProjectMappingCaches(ctx, v.root); err != nil {
			return fmt.Errorf("recover project %q mapping caches: %w", id, errors.Join(err, v.owner.Close()))
		}
		owner, err := recoverRetainedOwner(ctx, v.owner, budget, nil, nil, projectors[id])
		if err = errors.Join(err, v.owner.Close()); err != nil {
			return fmt.Errorf("recover project %q: %w", id, err)
		}
		owner.fatal = s.fatal
		s.projects = append(s.projects, &projectStorageHandle{
			servingStorage: &servingStorage{active: owner, source: owner},
			capture:        &s.capture,
		})
	}
	return nil
}

func (s *projectStorage) openPairedProjects(ctx context.Context, ids []string, projectors map[string]*ingest.EventProjector,
	key string, membership *volumeMembership,
) (err error) {
	a, b := s.primary, s.additional
	catalog, err := readProjectVolumeCatalog(b.root, ids)
	if err != nil {
		return err
	}
	if membership != nil && membership.Complete && catalog == nil {
		return errors.New("registered additional directory is missing its project volume catalog")
	}
	aNS, err := openPrivateProjectDirectory(a.dir, projectDirectory, membership == nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, aNS.Close()) }()
	budget := projectStorageBudget(2*len(ids), true)

	// Before first registration, recover each original raw authority under
	// its final owner lock. No additional project can admit an append
	// until every original cutoff and replacement identity is durable.
	registered := make([]registeredProject, 0, len(ids))
	if catalog == nil {
		for _, id := range ids {
			handle := s.newPairedHandle()
			entry, err := openOriginalProject(ctx, a, aNS, id, budget, projectors[id], handle, nil, registeredProject{}, membership == nil)
			if err != nil {
				return fmt.Errorf("recover original project %q: %w", id, err)
			}
			registered = append(registered, entry)
		}
	} else {
		for _, id := range ids {
			registered = append(registered, catalog[id])
		}
	}
	originalCatalog, err := originalProjectDigest(registered)
	if err != nil {
		return err
	}
	if membership != nil && membership.OriginalCatalog != "" && membership.OriginalCatalog != originalCatalog {
		return errors.New("original projects do not match their registered identities and append boundaries")
	}
	if membership == nil {
		pair := volumePair{Original: a.member, Additional: b.member, Projects: key, OriginalCatalog: originalCatalog}
		if err := a.installMembership(pair, originalVolume, false); err != nil {
			return err
		}
		if err := b.installMembership(pair, additionalVolume, true); err != nil {
			return err
		}
		membership = &volumeMembership{volumePair: pair}
	}

	bNS, err := openPrivateProjectDirectory(b.dir, projectDirectory, catalog == nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, bNS.Close()) }()
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry := catalog[id]
		if catalog == nil {
			entry = registered[i]
		} else {
			s.newPairedHandle()
		}
		handle := s.projects[i]
		// Activate a restored additional image before using its directory
		// for historical caches. Image verification needs an exact file set.
		active, err := recoverProjectVolume(ctx, b, bNS, id, budget, projectors[id], entry.Additional, false, nil, catalog == nil)
		if err != nil {
			return fmt.Errorf("recover additional project %q: %w", id, err)
		}
		handle.active = active.retained
		if catalog == nil {
			// An additional owner cannot have accepted writes before its
			// catalog is durable and the original membership is complete.
			next, err := retainedNextOrdinal(ctx, handle.active)
			if err != nil {
				return fmt.Errorf("check unregistered additional project %q: %w", id, err)
			}
			if next != 0 {
				return fmt.Errorf("unregistered additional project %q contains committed history", id)
			}
			registered[i].Additional = active.volume.member.Identity
		} else if _, err := openOriginalProject(ctx, a, aNS, id, budget, projectors[id], handle, active.volume, entry, false); err != nil {
			return fmt.Errorf("recover original project %q: %w", id, err)
		}
		handle.source = &volumeSource{original: handle.original, active: handle.active, cutoff: entry.Cutoff}
	}
	if catalog == nil {
		if err := writeProjectVolumeCatalog(b, registered); err != nil {
			return err
		}
	}
	if !membership.Complete {
		if err := b.dir.Sync(); err != nil {
			return err
		}
		if err := a.installMembership(membership.volumePair, originalVolume, true); err != nil {
			return err
		}
	}
	for i, handle := range s.projects {
		handle.active.fatal, handle.original.fatal = s.fatal, s.fatal
		if catalog == nil {
			if err := handle.original.installHistoricalEvents(ctx, handle.active.root, handle.active.dir); err != nil {
				return fmt.Errorf("recover historical event index for project %q: %w", ids[i], err)
			}
		}
	}
	return nil
}

func originalProjectDigest(entries []registeredProject) (string, error) {
	originals := slices.Clone(entries)
	for i := range originals {
		originals[i].Additional = volumeIdentity{}
	}
	slices.SortFunc(originals, func(a, b registeredProject) int { return strings.Compare(a.ID, b.ID) })
	data, err := json.Marshal(originals)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func (s *projectStorage) newPairedHandle() *projectStorageHandle {
	handle := &projectStorageHandle{servingStorage: &servingStorage{}, capture: &s.capture}
	s.projects = append(s.projects, handle)
	return handle
}

type recoveredProjectVolume struct {
	volume   *lockedVolume
	retained *retained
}

func openOriginalProject(ctx context.Context, root *lockedVolume, ns *os.File, id string, budget *checkpoint.Budget,
	projector *ingest.EventProjector, handle *projectStorageHandle, spool *lockedVolume, want registeredProject, create bool) (registeredProject, error) {
	project, err := recoverProjectVolume(ctx, root, ns, id, budget, projector, want.Original, true, spool, create)
	if err != nil {
		return registeredProject{}, err
	}
	handle.original = project.retained
	cutoff, err := retainedNextOrdinal(ctx, handle.original)
	if err != nil {
		return registeredProject{}, err
	}
	if want.ID != "" && want.Cutoff != cutoff {
		return registeredProject{}, errors.New("original project does not match its registered append boundary")
	}
	return registeredProject{ID: id, Original: project.volume.member.Identity, Cutoff: cutoff}, nil
}

func recoverProjectVolume(ctx context.Context, root *lockedVolume, ns *os.File, id string, budget *checkpoint.Budget,
	projector *ingest.EventProjector, want volumeIdentity, historical bool, spool *lockedVolume, create bool) (_ recoveredProjectVolume, err error) {
	v, err := lockProjectVolume(root, ns, id, create)
	if err != nil {
		return recoveredProjectVolume{}, err
	}
	defer func() { err = errors.Join(err, v.owner.Close()) }()
	if err := requireSingleVolume(v.root); err != nil {
		return recoveredProjectVolume{}, err
	}
	if want.Inode != 0 && v.member.Identity != want {
		return recoveredProjectVolume{}, errors.New("registered project directory identity changed")
	}
	if !create {
		if err := requireProjectAuthority(v.root); err != nil {
			return recoveredProjectVolume{}, err
		}
	}
	if err := recoverProjectMappingCaches(ctx, v.root); err != nil {
		return recoveredProjectVolume{}, err
	}
	owner, err := recoverVolume(ctx, v, budget, projector, historical, spool)
	if err != nil {
		return recoveredProjectVolume{}, err
	}
	if err := v.checkPath(); err != nil {
		return recoveredProjectVolume{}, errors.Join(err, closeStartupStorage(owner))
	}
	return recoveredProjectVolume{volume: v, retained: owner}, nil
}

// Runtime caches can exist only after activation of the writable authority.
// An unactivated restore image is verified with its exact file set intact.
func recoverProjectMappingCaches(ctx context.Context, root *os.Root) error {
	for _, name := range []string{"bog.authority", "bog.wal"} {
		if _, err := root.Lstat(name); err == nil {
			return history.RecoverMappingCaches(ctx, root)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func lockProjectVolume(parent *lockedVolume, ns *os.File, id string, create bool) (_ *lockedVolume, err error) {
	dir, err := openPrivateProjectDirectory(ns, id, create)
	if err != nil {
		return nil, err
	}
	v, lockErr := lockVolumeAt(filepath.Join(parent.member.Path, projectDirectory, id), pinnedFollowerDirectory(dir))
	if err := errors.Join(lockErr, dir.Close()); err != nil {
		if v != nil {
			err = errors.Join(err, v.owner.Close())
		}
		return nil, err
	}
	return v, nil
}

func requireProjectAuthority(root *os.Root) error {
	for _, name := range []string{"bog.authority", "bog.backup", "bog.commit"} {
		if _, err := root.Lstat(name); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return errors.New("registered project is missing its storage authority")
}

func readProjectVolumeCatalog(root *os.Root, ids []string) (_ map[string]registeredProject, err error) {
	f, err := root.OpenFile(projectVolumeCatalog, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if err := validateMembershipInfo(info); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxMembershipBytes+1))
	if err != nil {
		return nil, err
	}
	var entries []registeredProject
	if len(data) > maxMembershipBytes || strictjson.Unmarshal(data, &entries, strictjson.RejectUnknownMembers(true)) != nil || len(entries) != len(ids) {
		return nil, errors.New("invalid project volume catalog")
	}
	result := make(map[string]registeredProject, len(ids))
	for _, entry := range entries {
		if !slices.Contains(ids, entry.ID) || result[entry.ID].ID != "" || entry.Original.Inode == 0 ||
			entry.Additional.Inode == 0 || entry.Original == entry.Additional {
			return nil, errors.New("invalid project volume catalog entry")
		}
		result[entry.ID] = entry
	}
	return result, nil
}

func writeProjectVolumeCatalog(v *lockedVolume, entries []registeredProject) error {
	if info, err := v.root.Lstat(projectVolumeStage); err == nil {
		if err := validateMembershipInfo(info); err != nil {
			return err
		}
		if err := v.root.Remove(projectVolumeStage); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	data, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	if err := writeMembershipFile(v.root, projectVolumeStage, data); err != nil {
		return err
	}
	if err := v.root.Rename(projectVolumeStage, projectVolumeCatalog); err != nil {
		return err
	}
	return v.dir.Sync()
}

func (s *projectStorage) finishMappingInspection(ids []string) error {
	for _, v := range []*lockedVolume{s.primary, s.additional} {
		if v == nil {
			continue
		}
		for _, id := range ids {
			if err := removeMappingStage(v.root, id); err != nil {
				return err
			}
		}
		if err := v.dir.Sync(); err != nil {
			return err
		}
	}
	return nil
}
