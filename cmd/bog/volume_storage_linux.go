//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/wal"
)

// servingStorage owns the directories through listener drain. The original
// member is present only after expansion and is immutable while serving.
type servingStorage struct {
	active     *retained
	original   *retained
	activePath string
	source     servingSearchSource
}

type servingSearchSource interface {
	httpapi.PageSource
	httpapi.RequestSearchSource
	httpapi.PageSourceScanBound
	httpapi.EventSource
	httpapi.EventSourceAvailability
	httpapi.EventSourceScanBound
	httpapi.TimelineWatchSource
}

func openServingStorage(ctx context.Context, c config, verify func(*retained) error) (*servingStorage, error) {
	policy := storagePolicy{archives: true, ocsfDisabled: c.ocsfDisabled}
	if c.archiveURL != "" {
		var err error
		policy.archive, err = newS3Archive(c.archiveURL)
		if err != nil {
			return nil, err
		}
	}
	if c.additionalDir != "" {
		if verify != nil {
			return nil, wal.WithStoppedDirectory(c.dir, func(d wal.StoppedDirectory) error {
				return fenceVolumeOperation(d.Root(), c.dir, c.additionalDir, "upgrade verification")
			})
		}
		return openExpandedWithPolicy(ctx, c.dir, c.additionalDir, c.eventProjector, policy)
	}
	path, err := filepath.Abs(c.dir)
	if err != nil {
		return nil, err
	}
	s, err := openStandaloneRetained(ctx, c.dir, verify, c.eventProjector, policy)
	if err != nil {
		return nil, err
	}
	if runtime.GOMAXPROCS(0) == 1 {
		s.wal.PreferSerialCommitsDuringRawReads()
	}
	var source servingSearchSource = s
	if policy.archive != nil {
		source = archiveSearchSource{s}
	}
	return &servingStorage{active: s, activePath: path, source: source}, nil
}

func openExpandedStorage(ctx context.Context, primary, extra string, projector *ingest.EventProjector) (*servingStorage, error) {
	return openExpandedWithPolicy(ctx, primary, extra, projector, storagePolicy{archives: true})
}

func openExpandedWithPolicy(ctx context.Context, primary, extra string, projector *ingest.EventProjector, policy storagePolicy) (_ *servingStorage, err error) {
	aPath, err := canonicalVolumePath(primary)
	if err != nil {
		return nil, fmt.Errorf("resolve original data directory %q: %w", primary, err)
	}
	bPath, err := canonicalVolumePath(extra)
	if err != nil {
		return nil, fmt.Errorf("resolve additional data directory %q: %w", extra, err)
	}
	if aPath == bPath {
		return nil, fmt.Errorf("original and additional data directory resolve to the same path %q", aPath)
	}

	a, err := lockVolume(aPath)
	if err != nil {
		return nil, &startupStorageError{dir: aPath, err: err}
	}
	defer func() { err = errors.Join(err, a.owner.Close()) }()
	b, err := lockVolume(bPath)
	if err != nil {
		return nil, &startupStorageError{dir: bPath, err: err}
	}
	defer func() { err = errors.Join(err, b.owner.Close()) }()

	pair, err := prepareVolumePair(a, b, "")
	if err != nil {
		return nil, err
	}
	// Recover historical A using the same ordinary or selected authority
	// recovery. A never admits another append after this boundary is frozen.
	budget := retainedBudget(true)
	var spool *lockedVolume
	if pair != nil && !policy.ocsfDisabled {
		spool = b
	}
	historical, err := recoverVolumeWithPolicy(ctx, a, budget, projector, true, spool, policy)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, closeStartupStorage(historical))
		}
	}()
	cutoff, err := retainedNextOrdinal(ctx, historical)
	if err != nil {
		return nil, fmt.Errorf("recover original append boundary at %q: %w", aPath, err)
	}
	if pair != nil {
		if cutoff != pair.Cutoff {
			return nil, fmt.Errorf("original data directory %q does not match its registered append boundary", aPath)
		}
	} else {
		pair = &volumeMembership{volumePair: volumePair{Original: a.member, Additional: b.member, Cutoff: cutoff}}
		if err := a.installMembership(pair.volumePair, originalVolume, false); err != nil {
			return nil, fmt.Errorf("register original data directory %q: %w", aPath, err)
		}
		if err := b.installMembership(pair.volumePair, additionalVolume, true); err != nil {
			return nil, fmt.Errorf("register additional data directory %q: %w", bPath, err)
		}
	}
	if !pair.Complete {
		if err := a.installMembership(pair.volumePair, originalVolume, true); err != nil {
			return nil, fmt.Errorf("complete registration at %q: %w", aPath, err)
		}
	}
	if spool == nil && !policy.ocsfDisabled {
		if err := historical.installHistoricalEvents(ctx, b.root, b.dir); err != nil {
			return nil, fmt.Errorf("recover event index for %q: %w", aPath, err)
		}
	}

	active, err := recoverVolumeWithPolicy(ctx, b, budget, projector, false, nil, policy)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, closeStartupStorage(active))
		}
	}()
	for _, v := range []*lockedVolume{a, b} {
		if err := v.checkPath(); err != nil {
			return nil, fmt.Errorf("validate registered data directory %q: %w", v.member.Path, err)
		}
	}
	// The two directory handles now belong to the retained owners.
	source := &volumeSource{original: historical, active: active, cutoff: cutoff}
	return &servingStorage{active: active, original: historical, activePath: bPath, source: source}, nil
}

func prepareVolumePair(a, b *lockedVolume, projects string) (*volumeMembership, error) {
	if err := errors.Join(checkProjectRestore(a.root), checkProjectRestore(b.root)); err != nil {
		return nil, err
	}
	if projects == "" {
		if _, err := a.root.Lstat(projectDirectory); err == nil {
			return nil, errors.New("shared data directory requires -project-config")
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	am, err := a.membership()
	if err != nil {
		return nil, err
	}
	bm, err := b.membership()
	if err != nil {
		return nil, err
	}
	if am == nil && bm == nil {
		if err := b.emptyAdditional(false); err != nil {
			return nil, fmt.Errorf("admit additional data directory %q: %w", b.member.Path, err)
		}
		if err := removeMembershipStage(a.root); err != nil {
			return nil, fmt.Errorf("clear interrupted registration at %q: %w", a.member.Path, err)
		}
		if err := b.owner.SyncParent(); err != nil {
			return nil, fmt.Errorf("sync parent of additional data directory %q: %w", b.member.Path, err)
		}
		return nil, nil
	}
	if am == nil {
		return nil, fmt.Errorf("registered original data directory %q is missing its membership record", bm.Original.Path)
	}
	if am.Projects != projects {
		return nil, errors.New("registered shared volume projects differ from startup configuration")
	}
	if am.Role != originalVolume {
		return nil, fmt.Errorf("data directory %q is registered as additional; use %q as -data-dir", a.member.Path, am.Original.Path)
	}
	if err := errors.Join(verifyVolumeMember(am.Original, a.member), verifyVolumeMember(am.Additional, b.member)); err != nil {
		return nil, err
	}
	if bm != nil && (bm.Role != additionalVolume || bm.volumePair != am.volumePair) {
		return nil, fmt.Errorf("volume membership at %q disagrees with %q", b.member.Path, a.member.Path)
	}
	if err := a.dir.Sync(); err != nil {
		return nil, fmt.Errorf("sync registered original data directory %q: %w", a.member.Path, err)
	}
	if bm == nil {
		if am.Complete {
			return nil, fmt.Errorf("registered additional data directory %q is missing its membership record", b.member.Path)
		}
		if err := b.emptyAdditional(true); err != nil {
			return nil, fmt.Errorf("resume registration at %q: %w", b.member.Path, err)
		}
		if err := b.installMembership(am.volumePair, additionalVolume, true); err != nil {
			return nil, fmt.Errorf("resume registration at %q: %w", b.member.Path, err)
		}
	} else if err := b.dir.Sync(); err != nil {
		return nil, fmt.Errorf("sync registered additional data directory %q: %w", b.member.Path, err)
	}
	return am, nil
}

func recoverVolume(ctx context.Context, v *lockedVolume, budget *checkpoint.Budget, projector *ingest.EventProjector, historical bool, spool *lockedVolume) (*retained, error) {
	return recoverVolumeWithPolicy(ctx, v, budget, projector, historical, spool, storagePolicy{})
}

func recoverVolumeWithPolicy(ctx context.Context, v *lockedVolume, budget *checkpoint.Budget, projector *ingest.EventProjector, historical bool, spool *lockedVolume, policy storagePolicy) (*retained, error) {
	var root *os.Root
	var dir *os.File
	if spool != nil {
		root, dir = spool.root, spool.dir
	}
	s, err := recoverRetained(ctx, budget, nil, projector, policy, historical, root, dir, func(recover func(*wal.Log) error) error {
		_, err := v.owner.Recover(projector, recover)
		return err
	})
	if err != nil {
		return nil, &startupStorageError{dir: v.member.Path, err: err}
	}
	return s, nil
}

func retainedNextOrdinal(ctx context.Context, s *retained) (uint64, error) {
	c, err := s.wal.Capture(ctx)
	if err != nil {
		return 0, err
	}
	return c.NextOrdinal(), c.Release()
}

func closeStartupStorage(s *retained) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return s.close(ctx)
}

func (s *servingStorage) startMaintenance(manual bool) {
	if s.original != nil {
		s.original.startMaintenance(true)
	}
	s.active.startMaintenance(manual)
}

func (s *servingStorage) stopMaintenance() {
	s.active.stopMaintenance()
	if s.original != nil {
		s.original.stopMaintenance()
	}
}

func (s *servingStorage) close(ctx context.Context) error {
	if s.original == nil {
		return s.active.close(ctx)
	}
	// Historical maintenance may use the active directory's spool. Drain
	// both owners before releasing either directory lock.
	if err := s.original.drain(ctx); err != nil {
		return err
	}
	if err := s.active.drain(ctx); err != nil {
		return err
	}
	return errors.Join(s.original.wal.Close(), s.active.wal.Close())
}
