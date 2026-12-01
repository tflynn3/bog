package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/wal"
)

var _ httpapi.MappingController = (*projectMappingController)(nil)

type projectMappingBuilds struct {
	ctx         context.Context
	cancel      context.CancelFunc
	storage     *projectStorage
	target      *lockedVolume
	cacheBudget *checkpoint.Budget

	// Admit one builder per installation. Staging reuses per-segment and
	// per-frame scratch even when many projects have retained history.
	mu   sync.Mutex
	done chan struct{}
}

type projectMappingController struct {
	builds  *projectMappingBuilds
	project *projectStorageHandle
	id      string
	state   httpapi.MappingBuildState // under builds.mu
	active  []byte                    // runtime rules, under storage.capture
}

func (s *projectStorage) initMappingBuilds(ctx context.Context, ids []string, selected map[string]httpapi.MappingCandidate) {
	ctx, cancel := context.WithCancel(ctx)
	target := s.primary
	owners := len(ids)
	if s.additional != nil {
		target = s.additional
		owners *= 2
	}
	// Allow a current cache for every owner and leave room for a build
	// and readers of a predecessor. Raw checkpoint pins have their own budget.
	cacheBudget := checkpoint.NewBudget(checkpoint.Limits{checkpoint.PinnedGenerations: uint64(owners) + 4})
	builds := &projectMappingBuilds{ctx: ctx, cancel: cancel, storage: s, target: target, cacheBudget: cacheBudget}
	s.mappingBuilds = builds
	for i, project := range s.projects {
		id := ids[i]
		project.mapping = &projectMappingController{
			builds: builds, project: project, id: id, state: httpapi.MappingReady, active: selected[id].JSON,
		}
	}
}

func (b *projectMappingBuilds) stop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cancel()
}

func (b *projectMappingBuilds) join(ctx context.Context) error {
	b.mu.Lock()
	done := b.done
	b.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return fmt.Errorf("join OCSF mapping build (WAL remains open until exit): %w", ctx.Err())
		}
	}
	return nil
}

func (c *projectMappingController) StartMappingBuild(ctx context.Context, candidate httpapi.MappingCandidate) error {
	b := c.builds
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ctx.Err() != nil || ctx.Err() != nil {
		return httpapi.ErrMappingUnavailable
	}
	if b.done != nil {
		return httpapi.ErrMappingBuildBusy
	}
	c.state = httpapi.MappingBuilding
	b.done = make(chan struct{})
	go c.run(candidate)
	return nil
}

func (c *projectMappingController) MappingStatus(context.Context) (httpapi.MappingStatus, error) {
	c.builds.mu.Lock()
	defer c.builds.mu.Unlock()
	if c.state == httpapi.MappingReady && (!c.project.active.EventIndexReady() ||
		c.project.original != nil && !c.project.original.EventIndexReady()) {
		return httpapi.MappingStatus{}, httpapi.ErrMappingUnavailable
	}
	return httpapi.MappingStatus{State: c.state}, nil
}

func (c *projectMappingController) run(candidate httpapi.MappingCandidate) {
	b := c.builds
	err := c.build(b.ctx, candidate)
	state := httpapi.MappingReady
	if err != nil {
		state = httpapi.MappingFailed
		log.Printf("build OCSF mappings for project %q: %v", c.id, err)
	}
	if errors.Is(err, wal.ErrUncertain) {
		b.storage.fatal <- fmt.Errorf("project %q OCSF mapping selection requires recovery: %w", c.id, err)
	}
	b.mu.Lock()
	c.state = state
	close(b.done)
	b.done = nil
	b.mu.Unlock()
}

type mappingMember struct {
	owner   *retained
	cut     *retainedView
	history *history.EventMapping
	tail    *wal.EventIndexBuild
}

func (m *mappingMember) stage(ctx context.Context, spool *retained, budget *checkpoint.Budget, projector *ingest.EventProjector) (err error) {
	m.cut, err = m.owner.pin(ctx)
	if err != nil {
		return err
	}
	m.history, err = m.cut.reader.BuildEventMapping(ctx, spool.root, budget, projector)
	if err != nil {
		return err
	}
	m.tail, err = wal.NewEventIndexBuild(spool.root, spool.dir, m.cut.tail, projector)
	if err != nil {
		return err
	}
	_, err = m.tail.CatchUp(ctx, m.cut.tail, false)
	return err
}

func (m *mappingMember) close() error {
	var err error
	if m.cut != nil {
		err = m.cut.close()
	}
	if m.history != nil {
		err = errors.Join(err, m.history.Close())
	}
	if m.tail != nil {
		err = errors.Join(err, m.tail.Close())
	}
	return err
}

func (c *projectMappingController) build(ctx context.Context, candidate httpapi.MappingCandidate) (err error) {
	p := c.project
	active := &mappingMember{owner: p.active}
	members := []*mappingMember{active}
	if p.original != nil {
		members = append(members, &mappingMember{owner: p.original})
	}
	for _, member := range members {
		member.owner.maintenance.Lock()
		defer member.owner.maintenance.Unlock()
		defer member.owner.signalMaintenance()
		defer func() {
			if cleanup := member.close(); cleanup != nil {
				if err != nil {
					err = errors.Join(err, cleanup)
				} else {
					log.Printf("retire project %q mapping artifacts: %v", c.id, cleanup)
				}
			}
		}()
	}
	for _, member := range members {
		if err := member.stage(ctx, p.active, c.builds.cacheBudget, candidate.Projector); err != nil {
			return err
		}
	}
	target := c.builds.target
	defer func() {
		if err != nil && !errors.Is(err, wal.ErrUncertain) {
			err = errors.Join(err, removeMappingStage(target.root, c.id))
		}
	}()
	if err := stageMappingSelection(target.root, c.id, candidate.JSON); err != nil {
		return err
	}
	releases := make([]func() error, 2*len(members))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := active.catchUp(ctx); err != nil {
			return err
		}
		ok, err := c.publish(ctx, members, candidate, releases)
		if err != nil {
			return err
		}
		if ok {
			for _, release := range releases {
				if err := release(); err != nil {
					log.Printf("retire project %q mapping artifacts: %v", c.id, err)
				}
			}
			return nil
		}
	}
}

func (m *mappingMember) catchUp(ctx context.Context) (err error) {
	cut, err := m.owner.wal.Capture(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cut.Release()) }()
	_, err = m.tail.CatchUp(ctx, cut, false)
	return err
}

func (c *projectMappingController) publish(ctx context.Context, members []*mappingMember, candidate httpapi.MappingCandidate, releases []func() error) (bool, error) {
	// Pair mapping settings with backups, and pair the two members for
	// event queries. The active WAL fence excludes committed appends.
	p := c.project
	p.capture.RLock()
	defer p.capture.RUnlock()
	active := p.active
	writable := active.wal.BeginReplacement()
	defer writable.Close()

	cut, err := active.wal.Capture(ctx)
	if err != nil {
		return false, err
	}
	ok, err := members[0].tail.CatchUp(ctx, cut, true)
	if err = errors.Join(err, cut.Release(), ctx.Err()); err != nil || !ok {
		return false, err
	}
	active.mu.Lock()
	defer active.mu.Unlock()
	if p.original != nil {
		p.original.mu.Lock()
		defer p.original.mu.Unlock()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := publishMappingSelection(c.builds.target, c.id); err != nil {
		for _, member := range members {
			member.owner.wal.Fence(err)
		}
		return false, err
	}

	for i, member := range members {
		owner := member.owner
		replacement := writable
		if i != 0 {
			replacement = owner.wal.BeginReplacement()
			defer replacement.Close()
		}
		segments, release := owner.catalog.InstallMapping(member.history)
		releases[2*i], releases[2*i+1] = release, replacement.InstallEventIndex(member.tail)
		owner.current.EventSegments = segments
		owner.projector = candidate.Projector
		owner.eventIndexReady.Store(true)
	}
	c.active = candidate.JSON
	return true, nil
}
