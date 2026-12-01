//go:build linux

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"bog/internal/backup"
	"bog/internal/ingest"
)

const (
	sharedRestoreMarker = ".bog-shared-restore"
	sharedRestoreCopy   = ".bog-shared-restore-copy"
	sharedRestoreReady  = ".bog-shared-restore-ready"
	restoredConfig      = "projects.json"
	restoredMappings    = "bog.project-mappings"
)

func verifyBackupCommand(ctx context.Context, path string) (receipt backup.Receipt, err error) {
	bundle, err := backup.OpenShared(path)
	if err != nil {
		return backup.Receipt{}, err
	}
	if bundle == nil {
		return backup.VerifyWithReceipt(ctx, path)
	}
	defer func() { err = errors.Join(err, bundle.Close()) }()
	if _, err := validateSharedSettings(bundle); err != nil {
		return backup.Receipt{}, err
	}
	if err := bundle.Verify(ctx); err != nil {
		return backup.Receipt{}, err
	}
	return bundle.Receipt(), nil
}

func restoreBackupCommand(ctx context.Context, path, primary, extra string) (receipt backup.Receipt, err error) {
	bundle, err := backup.OpenShared(path)
	if err != nil {
		return backup.Receipt{}, err
	}
	if bundle == nil {
		if extra != "" {
			return backup.Receipt{}, errors.New("a legacy backup uses only -dest")
		}
		return backup.RestoreWithReceipt(ctx, path, primary)
	}
	defer func() { err = errors.Join(err, bundle.Close()) }()
	if (bundle.VolumeCount() == 2) != (extra != "") {
		return backup.Receipt{}, errors.New("-additional-data-dir is required exactly for paired shared backups")
	}
	cfg, err := validateSharedSettings(bundle)
	if err != nil {
		return backup.Receipt{}, err
	}
	source, err := canonicalVolumePath(path)
	if err != nil {
		return backup.Receipt{}, err
	}
	if err := restoreShared(ctx, bundle, cfg, source, primary, extra, nil); err != nil {
		return backup.Receipt{}, err
	}
	return bundle.Receipt(), nil
}

func validateSharedSettings(bundle *backup.SharedBundle) (projectConfigFile, error) {
	settings := bundle.Settings()
	file, err := decodeProjectConfig(settings.Config)
	if err != nil {
		return file, err
	}
	if _, err := compileProjectConfig(file); err != nil {
		return file, err
	}
	ids := slices.Clone(file.Projects)
	slices.Sort(ids)
	if !slices.Equal(ids, bundle.Projects()) {
		return file, errors.New("shared backup configuration and manifest project lists differ")
	}
	for _, id := range ids {
		data, found := settings.Mappings[id]
		if found != (file.Options[id].OCSFMappings != "") {
			return file, fmt.Errorf("shared backup mapping for project %q differs from configuration", id)
		}
		if found {
			if _, err := ingest.CompileEventMappings(data); err != nil {
				return file, fmt.Errorf("invalid backed up OCSF mapping for project %q", id)
			}
		}
	}
	return file, nil
}

// Each root is locked for the whole restoration. A marker authorizes retry
// only for this recovery point and these directory inodes. Copy directories
// can be rebuilt; ready directories have been synced and are installed by
// rename. The primary marker is removed last, after both roots are durable.
func restoreShared(ctx context.Context, bundle *backup.SharedBundle, cfg projectConfigFile, source, primary, extra string, beforeCommit func() error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	primary, err = restoreDestinationPath(primary)
	if err != nil {
		return err
	}
	if !separateProjectVolumes(source, primary) {
		return errors.New("restore destination must be outside the backup bundle")
	}
	if extra != "" {
		extra, err = restoreDestinationPath(extra)
		if err != nil {
			return err
		}
		if !separateProjectVolumes(source, extra) || !separateProjectVolumes(primary, extra) {
			return errors.New("restore destinations and backup bundle must be in separate directory trees")
		}
	}
	a, err := lockRestoreDestination(primary)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, a.owner.Close()) }()
	roots := []*lockedVolume{a}
	if extra != "" {
		b, err := lockRestoreDestination(extra)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, b.owner.Close()) }()
		roots = append(roots, b)
	}

	plan := struct {
		RecoveryPoint string
		Destinations  []volumeMember
	}{RecoveryPoint: bundle.Receipt().RecoveryPoint}
	for _, root := range roots {
		plan.Destinations = append(plan.Destinations, root.member)
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(encoded)
	token := hex.EncodeToString(sum[:])

	mappings := bundle.Settings().Mappings
	for id := range mappings {
		options := cfg.Options[id]
		options.OCSFMappings = filepath.Join(primary, restoredMappings, id+".json")
		cfg.Options[id] = options
	}
	config, err := strictjson.Marshal(cfg, strictjson.Deterministic(true))
	if err != nil {
		return err
	}
	if len(config) > maxProjectConfigBytes {
		return errors.New("replacement project configuration exceeds the startup size limit")
	}

	files := [][]string{{projectDirectory, restoredConfig}}
	if len(mappings) != 0 {
		files[0] = append(files[0], restoredMappings)
	}
	var pair volumePair
	if len(roots) == 2 {
		pair = volumePair{Original: roots[0].member, Additional: roots[1].member, Projects: projectVolumeKey(cfg.Projects)}
		files[0] = append(files[0], volumeMembershipFile)
		files = append(files, []string{projectDirectory, volumeMembershipFile})
	}
	attempts := make([]restoreRoot, 0, len(roots))
	for i, root := range roots {
		state, err := inspectRestoreRoot(root, token, files[i], i == 1 && attempts[0].marked)
		if err != nil {
			return fmt.Errorf("restore data directory %q: %w", root.member.Path, err)
		}
		attempts = append(attempts, state)
	}
	if attempts[0].marked {
		if err := bundle.Verify(ctx); err != nil {
			return err
		}
	}
	// Reserve both destinations before copying into either. The primary
	// marker is installed first so a retry can always identify the attempt.
	for _, attempt := range attempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := attempt.reserve(); err != nil {
			return fmt.Errorf("reserve restore data directory %q: %w", attempt.volume.member.Path, err)
		}
	}

	var originalCutoffs map[string]uint64
	for i, attempt := range attempts {
		counts, err := attempt.stage(ctx, bundle, i, func(stage *os.Root) error {
			if i == 0 {
				if err := stageRestoredSettings(stage, config, mappings); err != nil {
					return err
				}
			}
			if len(roots) == 2 {
				role := originalVolume
				if i == 1 {
					role = additionalVolume
				}
				data, err := json.Marshal(volumeMembership{Version: 1, Role: role, Complete: true, volumePair: pair})
				if err != nil {
					return err
				}
				return writeMembershipFile(stage, volumeMembershipFile, data)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("stage restore in %q: %w", attempt.volume.member.Path, err)
		}
		if i == 0 {
			originalCutoffs = counts
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Publish the additional root first. Both roots remain fenced by their
	// markers throughout installation, including across a process crash.
	for i := len(attempts) - 1; i >= 0; i-- {
		if err := attempts[i].install(); err != nil {
			return err
		}
	}
	if err := verifyRestoredSettings(roots[0].root, config, mappings); err != nil {
		return err
	}
	if len(roots) == 2 {
		if err := installRestoredCatalog(roots, pair, cfg.Projects, originalCutoffs); err != nil {
			return err
		}
	}
	if beforeCommit != nil {
		if err := beforeCommit(); err != nil {
			return err
		}
	}
	for _, root := range roots {
		if err := root.checkPath(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Once either marker is removed, complete the commit even if canceled.
	for i := len(attempts) - 1; i >= 0; i-- {
		if err := attempts[i].finish(); err != nil {
			return fmt.Errorf("%w: finish shared restore: %w", backup.ErrPublicationUncertain, err)
		}
	}
	return nil
}

func checkProjectRestore(root *os.Root) error {
	for _, name := range []string{sharedRestoreMarker, sharedRestoreCopy, sharedRestoreReady} {
		if _, err := root.Lstat(name); err == nil {
			return errors.New("shared restore is incomplete; retry restore-backup with the same bundle and destinations")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func restoreDestinationPath(path string) (string, error) {
	canonical, err := canonicalVolumePath(path)
	if !errors.Is(err, os.ErrNotExist) {
		return canonical, err
	}
	// An absent final component can be created. Reject a dangling symlink.
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return "", errors.Join(errors.New("unsafe restore destination"), err)
	}
	path = filepath.Clean(path)
	parent, err := canonicalVolumePath(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(path)), nil
}

func lockRestoreDestination(path string) (_ *lockedVolume, err error) {
	switch err := os.Mkdir(path, 0700); {
	case err == nil:
		if err := os.Chmod(path, 0700); err != nil {
			return nil, err
		}
	case !errors.Is(err, os.ErrExist):
		return nil, err
	}
	v, err := lockVolume(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, v.owner.Close())
		}
	}()
	info, err := v.dir.Stat()
	if err != nil {
		return nil, err
	}
	if info.Mode() != os.ModeDir|0700 {
		return nil, errors.New("shared restore destination must have mode 0700")
	}
	if err := v.owner.SyncParent(); err != nil {
		return nil, err
	}
	return v, nil
}

type restoreRoot struct {
	volume *lockedVolume
	token  string
	files  []string
	marked bool
	done   bool
}

func inspectRestoreRoot(v *lockedVolume, token string, files []string, allowDone bool) (_ restoreRoot, err error) {
	state := restoreRoot{volume: v, token: token, files: files}
	root := v.root
	marker, err := root.Readlink(sharedRestoreMarker)
	if err == nil {
		if marker != token {
			return state, errors.New("destination contains a different pending shared restore")
		}
		state.marked = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return state, err
	}
	dir, err := root.Open(".")
	if err != nil {
		return state, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	names, err := dir.Readdirnames(16)
	if err != nil && !errors.Is(err, io.EOF) {
		return state, err
	}
	if len(names) == 0 {
		return state, nil
	}
	if !state.marked && !allowDone {
		return state, errors.New("restore destination is not empty")
	}
	for _, name := range names {
		if slices.Contains(files, name) {
			continue
		}
		switch name {
		case sharedRestoreMarker, sharedRestoreCopy, sharedRestoreReady:
			if state.marked {
				continue
			}
		case projectVolumeCatalog:
			if allowDone || !slices.Contains(files, restoredConfig) {
				continue
			}
		case projectVolumeStage:
			if state.marked && !slices.Contains(files, restoredConfig) {
				continue
			}
		}
		return state, errors.New("restore destination contains unrelated data")
	}
	if !state.marked {
		// An additional member may have finished just before interruption.
		// It must contain every installed artifact and a registration catalog.
		for _, name := range append(slices.Clone(files), projectVolumeCatalog) {
			if !slices.Contains(names, name) {
				return state, errors.New("restore destination is missing an installed artifact")
			}
		}
		state.done = true
	}
	return state, nil
}

func (r restoreRoot) reserve() error {
	if !r.marked && !r.done {
		if err := r.volume.root.Symlink(r.token, sharedRestoreMarker); err != nil {
			return err
		}
	}
	return r.volume.dir.Sync()
}

func (r restoreRoot) stage(ctx context.Context, bundle *backup.SharedBundle, volume int, fill func(*os.Root) error) (map[string]uint64, error) {
	root := r.volume.root
	ready, err := restoreEntryExists(root, sharedRestoreReady)
	if err != nil {
		return nil, err
	}
	installed, err := restoreEntryExists(root, projectDirectory)
	if err != nil {
		return nil, err
	}
	verify := func(dir *os.Root) (map[string]uint64, error) {
		return inRestoreDirectory(dir, projectDirectory, func(ns *os.Root) (map[string]uint64, error) {
			return bundle.VerifyMaterializedVolume(ctx, volume, ns)
		})
	}
	if installed {
		return verify(root)
	}
	if ready {
		return inRestoreDirectory(root, sharedRestoreReady, verify)
	}
	// Only this transaction's marked, unpublished copy can be discarded.
	if exists, err := restoreEntryExists(root, sharedRestoreCopy); err != nil {
		return nil, err
	} else if exists {
		if err := root.RemoveAll(sharedRestoreCopy); err != nil {
			return nil, err
		}
	}
	if err := makeRestoreDirectory(root, sharedRestoreCopy); err != nil {
		return nil, err
	}
	counts, err := inRestoreDirectory(root, sharedRestoreCopy, func(stage *os.Root) (map[string]uint64, error) {
		if err := makeRestoreDirectory(stage, projectDirectory); err != nil {
			return nil, err
		}
		counts, err := inRestoreDirectory(stage, projectDirectory, func(ns *os.Root) (map[string]uint64, error) {
			counts, err := bundle.MaterializeVolume(ctx, volume, ns)
			return counts, errors.Join(err, syncRestoreDirectory(ns))
		})
		if err != nil {
			return nil, err
		}
		if err := fill(stage); err != nil {
			return nil, err
		}
		return counts, syncRestoreDirectory(stage)
	})
	if err != nil {
		return nil, err
	}
	if err := root.Rename(sharedRestoreCopy, sharedRestoreReady); err != nil {
		return nil, err
	}
	return counts, r.volume.dir.Sync()
}

func (r restoreRoot) install() error {
	if err := r.volume.checkPath(); err != nil {
		return err
	}
	if r.done {
		return nil
	}
	root := r.volume.root
	info, err := root.Lstat(sharedRestoreReady)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	ready := err == nil
	if ready && info.Mode() != os.ModeDir|0700 {
		return errors.New("unsafe shared restore directory")
	}
	for _, name := range r.files {
		old := filepath.Join(sharedRestoreReady, name)
		staged, err := restoreEntryExists(root, old)
		if err != nil {
			return err
		}
		installed, err := restoreEntryExists(root, name)
		if err != nil {
			return err
		}
		switch {
		case staged && !installed:
			if err := root.Rename(old, name); err != nil {
				return err
			}
		case installed && !staged:
			// A previous attempt installed this artifact. Verify it before
			// committing and leave anything unexpected in place.
		default:
			return errors.New("restore artifact is missing or conflicts with installed data")
		}
	}
	if err := r.volume.dir.Sync(); err != nil {
		return err
	}
	if ready {
		if err := inRestoreDir(root, sharedRestoreReady, syncRestoreDirectory); err != nil {
			return err
		}
		if err := root.Remove(sharedRestoreReady); err != nil {
			return err
		}
	}
	return r.volume.dir.Sync()
}

func (r restoreRoot) finish() error {
	if r.done {
		return r.volume.dir.Sync()
	}
	if err := r.volume.root.Remove(sharedRestoreMarker); err != nil {
		return err
	}
	return r.volume.dir.Sync()
}

func installRestoredCatalog(roots []*lockedVolume, pair volumePair, ids []string, cutoffs map[string]uint64) (err error) {
	var namespaces []*os.File
	defer func() {
		for _, ns := range namespaces {
			err = errors.Join(err, ns.Close())
		}
	}()
	for i, root := range roots {
		m, err := root.membership()
		if err != nil {
			return err
		}
		role := originalVolume
		if i == 1 {
			role = additionalVolume
		}
		if m == nil || m.volumePair != pair || m.Role != role || !m.Complete {
			return errors.New("installed shared restore membership differs")
		}
		ns, err := openPrivateProjectDirectory(root.dir, projectDirectory, false)
		if err != nil {
			return err
		}
		namespaces = append(namespaces, ns)
	}
	var entries []registeredProject
	for _, id := range ids {
		a, err := projectIdentity(roots[0], namespaces[0], id)
		if err != nil {
			return err
		}
		b, err := projectIdentity(roots[1], namespaces[1], id)
		if err != nil {
			return err
		}
		entries = append(entries, registeredProject{ID: id, Original: a, Additional: b, Cutoff: cutoffs[id]})
	}
	b := roots[1]
	existing, err := readProjectVolumeCatalog(b.root, ids)
	if err != nil {
		return err
	}
	if existing == nil {
		return writeProjectVolumeCatalog(b, entries)
	}
	for _, entry := range entries {
		if existing[entry.ID] != entry {
			return errors.New("installed shared restore project membership differs")
		}
	}
	return b.dir.Sync()
}

func projectIdentity(root *lockedVolume, namespace *os.File, id string) (volumeIdentity, error) {
	v, err := lockProjectVolume(root, namespace, id, false)
	if err != nil {
		return volumeIdentity{}, err
	}
	return v.member.Identity, v.owner.Close()
}

func stageRestoredSettings(stage *os.Root, config []byte, mappings map[string][]byte) error {
	if err := writeMembershipFile(stage, restoredConfig, config); err != nil || len(mappings) == 0 {
		return err
	}
	if err := makeRestoreDirectory(stage, restoredMappings); err != nil {
		return err
	}
	return inRestoreDir(stage, restoredMappings, func(dir *os.Root) error {
		for id, data := range mappings {
			if err := writeMembershipFile(dir, id+".json", data); err != nil {
				return err
			}
		}
		return syncRestoreDirectory(dir)
	})
}

func makeRestoreDirectory(root *os.Root, name string) error {
	if err := root.Mkdir(name, 0700); err != nil {
		return err
	}
	return root.Chmod(name, 0700)
}

func verifyRestoredSettings(root *os.Root, config []byte, mappings map[string][]byte) error {
	if err := checkRestoredFile(root, restoredConfig, config); err != nil || len(mappings) == 0 {
		return err
	}
	return inRestoreDir(root, restoredMappings, func(dir *os.Root) error {
		for id, data := range mappings {
			if err := checkRestoredFile(dir, id+".json", data); err != nil {
				return err
			}
		}
		return nil
	})
}

func checkRestoredFile(root *os.Root, name string, want []byte) (err error) {
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Mode() != 0600 || info.Size() != int64(len(want)) || validateMembershipInfo(info) != nil {
		return errors.New("installed shared restore settings differ")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(len(want)+1)))
	if err != nil {
		return err
	}
	if !bytes.Equal(data, want) {
		return errors.New("installed shared restore settings differ")
	}
	return nil
}

func syncRestoreDirectory(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func restoreEntryExists(root *os.Root, name string) (bool, error) {
	_, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func inRestoreDir(parent *os.Root, name string, fn func(*os.Root) error) error {
	_, err := inRestoreDirectory(parent, name, func(dir *os.Root) (struct{}, error) {
		return struct{}{}, fn(dir)
	})
	return err
}

func inRestoreDirectory[T any](parent *os.Root, name string, fn func(*os.Root) (T, error)) (result T, err error) {
	info, err := parent.Lstat(name)
	if err != nil {
		return result, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if info.Mode() != os.ModeDir|0700 || !ok || stat.Uid != uint32(os.Geteuid()) {
		return result, errors.New("unsafe shared restore directory")
	}
	dir, err := parent.OpenRoot(name)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	opened, err := dir.Stat(".")
	if err != nil {
		return result, err
	}
	if !os.SameFile(info, opened) {
		return result, errors.New("shared restore directory changed during open")
	}
	return fn(dir)
}
