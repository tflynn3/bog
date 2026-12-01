//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/wal"
)

const (
	projectDirectory      = "bog.projects"
	maxProjectConnections = 64
	projectQueryCaptures  = 64
)

type projectStorage struct {
	parent *wal.DirectoryOwner
	owners []*retained
	fatal  chan error
}

func serveProjects(ctx context.Context, c config) error {
	return serveProjectsWithProjectors(ctx, c, nil)
}

func serveProjectsWithProjectors(ctx context.Context, c config, load func(projectConfig) (map[string]*ingest.EventProjector, error)) (result error) {
	cfg, err := loadProjectConfig(c.projectConfig)
	if err != nil {
		return err
	}
	if err := cfg.validateSearchConcurrency(c.queryConcurrency); err != nil {
		return err
	}
	var projectors map[string]*ingest.EventProjector
	if load != nil {
		projectors, err = load(cfg)
		if err != nil {
			return err
		}
	} else {
		for _, options := range cfg.options {
			if options.OCSFMappings != "" {
				return errors.New("project OCSF mappings require a projector loader")
			}
		}
	}
	storage, err := openProjectStorageWithProjectors(ctx, c.dir, cfg.ids, projectors)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, boundedShutdown(storage.close))
	}
	writes, searches := newProjectGates(cfg)
	follow, err := prepareProjectFollowers(cfg, storage, writes)
	if err != nil {
		return errors.Join(err, boundedShutdown(storage.close))
	}
	startedFollowers := false
	var closeFollowersOnce sync.Once
	var closeFollowersErr error
	closeFollowers := func() error {
		closeFollowersOnce.Do(func() { closeFollowersErr = follow.close() })
		return closeFollowersErr
	}
	defer func() {
		result = errors.Join(result, follow.workerError())
		if !startedFollowers {
			result = errors.Join(result, closeFollowers())
		}
	}()
	limits := httpapi.QueryResourceLimits{ResponseBytes: 32 << 20, ScanBytes: aggregateScanBytes, Captures: projectQueryCaptures}
	signalUncertain := sync.OnceFunc(func() {
		storage.fatal <- errors.New("project WAL commit outcome uncertain")
	})
	shared := httpapi.NewProjectQueryResources(limits, min(c.queryConcurrency, maxProjectConnections), signalUncertain)
	live, stopLive := context.WithCancel(context.Background())
	defer stopLive()
	apis := make([]*httpapi.API, 0, len(storage.owners))
	projects := make(map[string]httpapi.ProjectHandlers, len(storage.owners))
	for i, owner := range storage.owners {
		id := cfg.ids[i]
		api := httpapi.NewWithPageSourceAndQueryResources(owner, owner, c.maxResponseBytes, c.queryConcurrency, c.queryWorkBudget, limits, shared)
		apis = append(apis, api)
		projects[id] = httpapi.ProjectHandlers{
			API: api, Tail: liveHandler(live, owner.wal),
			WriteAdmission: writes[id], SearchAdmission: searches[id],
		}
	}
	handler := httpapi.NewProjectHandlerWithTimeline(cfg.policy, cfg.accounts, projects, storage.statusProvider(writes, searches),
		shared, c.maxResponseBytes, c.queryWorkBudget)
	closeAll := func(ctx context.Context) error {
		var err error
		for _, api := range apis {
			err = errors.Join(err, api.Close(ctx))
		}
		if err != nil {
			return err
		}
		return errors.Join(closeFollowers(), storage.close(ctx))
	}
	listener, err := listenHTTP(c.addr)
	if err != nil {
		return errors.Join(err, boundedShutdown(closeAll))
	}
	for _, owner := range storage.owners {
		owner.startMaintenance(false)
	}
	startedFollowers = true
	follow.start()
	server := newHTTPServer(handler)
	server.MaxHeaderBytes = 16 << 10
	server.DisableGeneralOptionsHandler = true
	return serveHTTP(ctx, limitHTTPConnections(listener, maxProjectConnections), server, httpLifecycle{
		fatal: storage.fatal, workerFailed: follow.failed,
		wait:        follow.wait,
		drainFailed: func() error { return nil },
		stop: func() {
			follow.stop()
			stopLive()
			for _, owner := range storage.owners {
				owner.stopMaintenance()
			}
		},
		close: closeAll,
	})
}

func validateProjectAddress(addr string) error {
	bind, err := netip.ParseAddrPort(addr)
	if err != nil || bind.Addr().Zone() != "" || !bind.Addr().Unmap().IsLoopback() {
		return errors.New("-project-config requires a literal loopback -addr with a numeric port")
	}
	return nil
}

func openProjectStorage(ctx context.Context, path string, ids []string) (_ *projectStorage, err error) {
	return openProjectStorageWithProjectors(ctx, path, ids, nil)
}

func openProjectStorageWithProjectors(ctx context.Context, path string, ids []string, projectors map[string]*ingest.EventProjector) (_ *projectStorage, err error) {
	parent, err := wal.LockDirectory(path)
	if err != nil {
		return nil, fmt.Errorf("lock shared data directory: %w", err)
	}
	// Each owner can report one terminal maintenance failure. Leave one
	// further slot for signaling an uncertain append from the HTTP side.
	storage := &projectStorage{parent: parent, fatal: make(chan error, len(ids)+1)}
	defer func() {
		if err != nil {
			err = errors.Join(err, boundedShutdown(storage.close))
		}
	}()

	root, dir := parent.Directory()
	for _, name := range []string{"bog.wal", "bog.commit", "bog.authority", ordinaryManifest,
		"bog.backup", "bog.wal.tail", volumeMembershipFile, volumeMembershipComplete, volumeMembershipStage} {
		if _, err := root.Lstat(name); err == nil {
			return nil, errors.New("shared data directory contains standalone storage")
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect shared data directory: %w", err)
		}
	}
	if err := parent.SyncParent(); err != nil {
		return nil, fmt.Errorf("sync parent of shared data directory: %w", err)
	}
	namespace, err := openPrivateProjectDirectory(dir, projectDirectory)
	if err != nil {
		return nil, fmt.Errorf("open project namespace: %w", err)
	}
	defer func() { err = errors.Join(err, namespace.Close()) }()

	// All publishers, catalogs, and recovery work charge the same budget.
	// Count baseline generations and maintenance readers separately from
	// the aggregate pools for extra generations and HTTP captures.
	budget := checkpoint.NewBudget(checkpoint.Limits{
		checkpoint.StagingBytes:      4 << 30,
		checkpoint.ReplayTailBytes:   wal.MaxTailBytes,
		checkpoint.PinnedGenerations: uint64(len(ids)) + 4,
		checkpoint.LiveCaptures:      uint64(len(ids)) + projectQueryCaptures,
	})
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		owner, err := openProjectOwner(ctx, namespace, id, budget, projectors[id])
		if err != nil {
			return nil, fmt.Errorf("recover project %q: %w", id, err)
		}
		owner.fatal = storage.fatal
		storage.owners = append(storage.owners, owner)
	}
	return storage, nil
}

func openProjectOwner(ctx context.Context, namespace *os.File, id string, budget *checkpoint.Budget, projector *ingest.EventProjector) (_ *retained, err error) {
	dir, err := openPrivateProjectDirectory(namespace, id)
	if err != nil {
		return nil, err
	}
	// The proc path names the checked directory inode, even if an ancestor
	// path changes. The owner takes independent handles and the WAL lock.
	owner, lockErr := wal.LockDirectory(pinnedFollowerDirectory(dir))
	closeErr := dir.Close()
	if lockErr != nil {
		return nil, errors.Join(lockErr, closeErr)
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	if closeErr != nil {
		return nil, closeErr
	}
	return recoverRetainedOwner(ctx, owner, budget, nil, nil, projector)
}

func openPrivateProjectDirectory(parent *os.File, name string) (_ *os.File, err error) {
	// Both the namespace and project IDs are single safe path components.
	if err := os.Mkdir(filepath.Join(pinnedFollowerDirectory(parent), name), 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	fd, err := syscall.Openat(int(parent.Fd()), name, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), name)
	defer func() {
		if err != nil {
			err = errors.Join(err, dir.Close())
		}
	}()
	info, err := dir.Stat()
	if err != nil {
		return nil, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) || info.Mode() != os.ModeDir|0700 {
		return nil, errors.New("project directories must be service-owned and mode 0700")
	}
	if err := parent.Sync(); err != nil {
		return nil, fmt.Errorf("sync project parent: %w", err)
	}
	return dir, nil
}

func (s *projectStorage) close(ctx context.Context) error {
	var err error
	for _, owner := range s.owners {
		err = errors.Join(err, owner.drain(ctx))
	}
	if err = errors.Join(err, ctx.Err()); err != nil {
		return err
	}
	// Drain every owner before releasing any WAL lock. The shared
	// directory lock is held until the last project has closed.
	for _, owner := range s.owners {
		err = errors.Join(err, owner.wal.Close())
	}
	return errors.Join(err, s.parent.Close())
}
