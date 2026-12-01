//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

const (
	projectDirectory      = "bog.projects"
	maxProjectConnections = 64
	projectQueryCaptures  = 64
)

type projectStorage struct {
	primary, additional *lockedVolume
	projects            []*projectStorageHandle
	fatal               chan error
	capture             sync.RWMutex
}

type projectStorageHandle struct {
	*servingStorage
	capture *sync.RWMutex
}

func (p *projectStorageHandle) Append(payload []byte, rows []store.Row) error {
	return p.AppendContext(context.Background(), payload, rows)
}

func (p *projectStorageHandle) AppendContext(ctx context.Context, payload []byte, rows []store.Row) error {
	return p.active.appendContext(ctx, payload, rows, p.capture)
}

func serveProjects(ctx context.Context, c config) error {
	return serveProjectsWithProjectors(ctx, c, nil)
}

func serveProjectsWithProjectors(ctx context.Context, c config, load func(projectConfig) (map[string]*ingest.EventProjector, map[string][]byte, error)) error {
	cfg, err := loadProjectConfig(c.projectConfig)
	if err != nil {
		return err
	}
	if err := cfg.validateSearchConcurrency(c.queryConcurrency); err != nil {
		return err
	}
	var projectors map[string]*ingest.EventProjector
	var mappings map[string][]byte
	if load != nil {
		projectors, mappings, err = load(cfg)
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
	storage, err := openProjectVolumes(ctx, c.dir, c.additionalDir, cfg.ids, projectors)
	if err != nil {
		return err
	}
	return serveProjectListener(ctx, c, cfg, mappings, storage)
}

func serveProjectListener(ctx context.Context, c config, cfg projectConfig, mappings map[string][]byte, storage *projectStorage) (result error) {
	if err := ctx.Err(); err != nil {
		return errors.Join(err, boundedShutdown(storage.close))
	}
	scheduleState, err := loadBackupSchedule(storage.primary)
	if err != nil {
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
	apis := make([]*httpapi.API, 0, len(storage.projects))
	projects := make(map[string]httpapi.ProjectHandlers, len(storage.projects))
	for i, project := range storage.projects {
		id := cfg.ids[i]
		api := httpapi.NewWithPageSourceAndQueryResources(project.source, project, c.maxResponseBytes, c.queryConcurrency, c.queryWorkBudget, limits, shared)
		apis = append(apis, api)
		projects[id] = httpapi.ProjectHandlers{
			API: api, Tail: liveHandler(live, project.active.wal),
			WriteAdmission: writes[id], SearchAdmission: searches[id],
		}
	}
	var backups http.Handler
	var service *backupService
	backupCtx, stopBackups := context.WithCancel(ctx)
	defer stopBackups()
	if c.upgrade.backupDir != "" {
		service = newBackupService(c.upgrade.backupDir, storage.backupExporter(cfg, mappings))
		backups = service.handler(backupCtx)
	}
	var scheduleSnapshot func() *httpapi.BackupScheduleStatus
	if c.backupInterval > 0 {
		scheduleSnapshot = scheduleState.snapshot
	}
	status := storage.statusProvider(writes, searches, scheduleSnapshot, fileFollowErrorsSnapshot(follow))
	handler := httpapi.NewProjectHandlerWithBackup(cfg.policy, cfg.accounts, projects, status,
		shared, c.maxResponseBytes, c.queryWorkBudget, backups)
	var scheduleDone <-chan struct{}
	closeAll := func(ctx context.Context) error {
		if scheduleDone != nil {
			select {
			case <-scheduleDone:
			case <-ctx.Done():
				return fmt.Errorf("join backup scheduler (WAL remains open until exit): %w", ctx.Err())
			}
		}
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
	for _, owner := range storage.projects {
		owner.startMaintenance(false)
	}
	startedFollowers = true
	follow.start()
	server := newHTTPServer(handler)
	server.MaxHeaderBytes = 16 << 10
	server.DisableGeneralOptionsHandler = true
	if c.backupInterval > 0 {
		scheduler := backupScheduler{service: service, state: scheduleState, verify: verifyBackupCommand}
		done := make(chan struct{})
		scheduleDone = done
		go func() {
			defer close(done)
			scheduler.run(backupCtx, c.backupInterval)
		}()
	}
	return serveHTTP(ctx, limitHTTPConnections(listener, maxProjectConnections), server, httpLifecycle{
		fatal: storage.fatal, workerFailed: follow.failed,
		wait:        follow.wait,
		drainFailed: func() error { return nil },
		stop: func() {
			stopBackups()
			follow.stop()
			stopLive()
			for _, owner := range storage.projects {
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

func openProjectStorageWithProjectors(ctx context.Context, path string, ids []string, projectors map[string]*ingest.EventProjector) (*projectStorage, error) {
	return openProjectVolumes(ctx, path, "", ids, projectors)
}

func projectStorageBudget(owners int, paired bool) *checkpoint.Budget {
	captures := projectQueryCaptures
	if paired {
		captures *= 2
	}
	// Each owner needs a baseline generation, a maintenance reader, and
	// space for one installation backup reader.
	return checkpoint.NewBudget(checkpoint.Limits{
		checkpoint.StagingBytes:      4 << 30,
		checkpoint.ReplayTailBytes:   wal.MaxTailBytes,
		checkpoint.PinnedGenerations: uint64(owners) + 4,
		checkpoint.LiveCaptures:      uint64(2*owners + captures),
	})
}

func openPrivateProjectDirectory(parent *os.File, name string, create bool) (_ *os.File, err error) {
	// Both the namespace and project IDs are single safe path components.
	if create {
		if err := os.Mkdir(filepath.Join(pinnedFollowerDirectory(parent), name), 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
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
	if create {
		if err := parent.Sync(); err != nil {
			return nil, fmt.Errorf("sync project parent: %w", err)
		}
	}
	return dir, nil
}

func (s *projectStorage) close(ctx context.Context) error {
	var err error
	for _, project := range s.projects {
		if project.active != nil {
			err = errors.Join(err, project.active.drain(ctx))
		}
		if project.original != nil {
			err = errors.Join(err, project.original.drain(ctx))
		}
	}
	if err = errors.Join(err, ctx.Err()); err != nil {
		return err
	}
	// Keep both roots and every child locked until all owners have drained.
	for _, project := range s.projects {
		if project.active != nil {
			err = errors.Join(err, project.active.wal.Close())
		}
		if project.original != nil {
			err = errors.Join(err, project.original.wal.Close())
		}
	}
	if s.additional != nil {
		err = errors.Join(err, s.additional.owner.Close())
	}
	return errors.Join(err, s.primary.owner.Close())
}
