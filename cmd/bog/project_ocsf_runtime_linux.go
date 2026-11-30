//go:build linux

package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/wal"
)

type projectOptions struct {
	FollowFiles    []string `json:"follow_files"`
	FollowJournals []string `json:"follow_journals"`
	FollowJournal  bool     `json:"follow_journal"`
	Mappings       string   `json:"ocsf_mappings"`
}

// Read and validate the private configuration once, keeping diagnostics free of
// account credentials, source paths, and mapping contents.
func loadProjectOptions(path string) (_ projectConfig, _ map[string]projectOptions, _ map[string]*ingest.EventProjector, err error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return projectConfig{}, nil, nil, errors.New("open project configuration file")
	}
	defer func() {
		if e := f.Close(); e != nil {
			err = errors.Join(err, errors.New("close project configuration file"))
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return projectConfig{}, nil, nil, errors.New("stat project configuration file")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) || !privateFile(info.Mode()) {
		return projectConfig{}, nil, nil, errors.New("project configuration must be a service-owned regular file with mode 0600 or 0400")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxProjectConfigBytes+1))
	if err != nil {
		return projectConfig{}, nil, nil, errors.New("read project configuration file")
	}
	if len(data) > maxProjectConfigBytes {
		return projectConfig{}, nil, nil, errors.New("project configuration file exceeds size limit")
	}
	var file struct {
		Projects []string                  `json:"projects"`
		Accounts map[string]projectAccount `json:"accounts"`
		Options  map[string]projectOptions `json:"project_options"`
	}
	if err := json.Unmarshal(data, &file, json.RejectUnknownMembers(true)); err != nil {
		return projectConfig{}, nil, nil, errors.New("invalid project configuration JSON")
	}
	cfg, err := compileProjectConfig(projectConfigFile{Projects: file.Projects, Accounts: file.Accounts})
	if err != nil {
		return projectConfig{}, nil, nil, err
	}
	declared := make(map[string]bool, len(cfg.ids))
	for _, id := range cfg.ids {
		declared[id] = true
	}
	for id, opt := range file.Options {
		if !declared[id] {
			return projectConfig{}, nil, nil, errors.New("project options reference undeclared project")
		}
		for _, path := range append(append([]string{}, opt.FollowFiles...), opt.FollowJournals...) {
			if !filepath.IsAbs(path) {
				return projectConfig{}, nil, nil, fmt.Errorf("project %q: source path must be absolute", id)
			}
		}
	}
	projectors := make(map[string]*ingest.EventProjector, len(file.Options))
	for _, id := range cfg.ids {
		if path := file.Options[id].Mappings; path != "" {
			projector, e := loadOCSFMappings(path)
			if e != nil {
				return projectConfig{}, nil, nil, fmt.Errorf("project %q: invalid OCSF mappings", id)
			}
			projectors[id] = projector
		}
	}
	return cfg, file.Options, projectors, nil
}

func serveProjectsWithProjectors(ctx context.Context, c config) error {
	cfg, options, projectors, err := loadProjectOptions(c.projectConfig)
	if err != nil {
		return err
	}
	storage, err := openProjectStorageWithProjectors(ctx, c.dir, cfg.ids, projectors)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, boundedShutdown(storage.close))
	}
	followersByProject := make([]*followers, 0, len(storage.owners))
	closeFollowers := func() error {
		var err error
		for _, f := range followersByProject {
			err = errors.Join(err, f.workerError(), f.close())
		}
		return err
	}
	for i, owner := range storage.owners {
		opt := options[cfg.ids[i]]
		paths := followFlags(opt.FollowFiles)
		dir := pinnedFollowerDirectory(owner.dir)
		f, e := prepareFollowers(&paths, dir, owner.AppendContext)
		if e == nil {
			followersByProject = append(followersByProject, f)
			if opt.FollowJournal {
				e = f.addJournal("", dir, owner.AppendContext)
			}
			for _, path := range opt.FollowJournals {
				if e == nil {
					e = f.addJournal(path, dir, owner.AppendContext)
				}
			}
		}
		if e != nil {
			return errors.Join(fmt.Errorf("prepare sources for project %q: %w", cfg.ids[i], e), closeFollowers(), boundedShutdown(storage.close))
		}
	}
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
		api := httpapi.NewWithPageSourceAndQueryResources(owner, owner, c.maxResponseBytes, c.queryConcurrency, c.queryWorkBudget, limits, shared)
		apis = append(apis, api)
		projects[cfg.ids[i]] = httpapi.ProjectHandlers{API: api, Tail: liveHandler(live, owner.wal)}
	}
	handler := httpapi.NewProjectHandlerWithTimeline(cfg.policy, cfg.accounts, projects, storage.statusProvider(),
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
	for _, f := range followersByProject {
		f.start()
		go func(f *followers) {
			select {
			case <-f.failed:
				storage.fatal <- f.workerError()
			case <-f.done:
			}
		}(f)
	}
	server := newHTTPServer(handler)
	server.MaxHeaderBytes = 16 << 10
	server.DisableGeneralOptionsHandler = true
	return serveHTTP(ctx, limitHTTPConnections(listener, maxProjectConnections), server, httpLifecycle{
		fatal: storage.fatal,
		stop: func() {
			stopLive()
			for _, f := range followersByProject {
				f.stop()
			}
			for _, owner := range storage.owners {
				owner.stopMaintenance()
			}
		},
		wait: func(ctx context.Context) error {
			var err error
			for _, f := range followersByProject {
				err = errors.Join(err, f.wait(ctx))
			}
			return err
		},
		close: closeAll,
	})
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
		owner, err := openProjectOwnerWithProjector(ctx, namespace, id, budget, projectors[id])
		if err != nil {
			return nil, fmt.Errorf("recover project %q: %w", id, err)
		}
		owner.fatal = storage.fatal
		storage.owners = append(storage.owners, owner)
	}
	return storage, nil
}

func openProjectOwnerWithProjector(ctx context.Context, namespace *os.File, id string, budget *checkpoint.Budget, projector *ingest.EventProjector) (_ *retained, err error) {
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
