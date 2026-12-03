package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"syscall"

	"bog/internal/history"
	"bog/internal/wal"
)

const historicalEventCacheName = "bog.historical-events"

func (s *retained) installHistoricalEvents(ctx context.Context, root *os.Root, dir *os.File) error {
	if err := s.catalog.Close(); err != nil {
		return err
	}
	s.eventSpoolRoot, s.eventSpoolDir = root, dir
	s.catalog = history.NewHistoricalEventCatalog(s.budget, s.projector, s.openHistoricalEventCache)
	if err := s.installStartup(ctx, s.current.ID, s.manifest == ordinaryManifest); err != nil {
		return err
	}
	if len(s.startupRetired) != 0 {
		s.startupRetired = nil
		if err := s.recoverRetiredGenerations(ctx); err != nil {
			return err
		}
	}
	return s.recoverEventIndex(ctx)
}

func (s *retained) recoverEventIndex(ctx context.Context) error {
	if err := s.rebuildEventIndex(ctx); errors.Is(err, wal.ErrEventIndexNoSpace) {
		log.Printf("event index unavailable: %v", err)
	} else {
		return err
	}
	return nil
}

func (s *retained) openHistoricalEventCache() (*os.File, error) {
	if s.historicalEventCache != nil {
		return s.historicalEventCache, nil
	}
	root := s.eventSpoolRoot
	if err := root.Mkdir(historicalEventCacheName, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("create historical event cache: %w", err)
	}
	dir, err := root.OpenFile(historicalEventCacheName, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open historical event cache: %w", err)
	}
	info, err := dir.Stat()
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return nil, errors.Join(errors.New("unsafe historical event cache directory"), dir.Close())
	}
	s.historicalEventCache = dir
	return dir, nil
}

func (s *retained) closeHistoricalEventCache() error {
	if s.historicalEventCache == nil {
		return nil
	}
	err := s.historicalEventCache.Close()
	s.historicalEventCache = nil
	return err
}

// EventIndexReady reports whether storage can proceed without index recovery.
func (s *retained) EventIndexReady() bool { return s.policy.ocsfDisabled || s.eventIndexReady.Load() }

// rebuildEventIndex runs during startup or on the single maintenance worker.
// Keep admission closed until the WAL has installed the complete index.
func (s *retained) rebuildEventIndex(ctx context.Context) error {
	var err error
	if s.eventSpoolRoot != nil {
		err = s.wal.EnableEventSearchIn(ctx, s.eventSpoolRoot, s.eventSpoolDir)
	} else {
		err = s.wal.EnableEventSearch(ctx)
	}
	if err != nil {
		return err
	}
	s.eventIndexReady.Store(true)
	return nil
}
