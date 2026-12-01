//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"bog/internal/backup"
	"bog/internal/wal"
)

type projectBackupView struct {
	owner *retained
	view  *retainedView
}

func (s *projectStorage) backupExporter(cfg projectConfig, mappings map[string][]byte) func(context.Context, string) (backup.Receipt, error) {
	return func(ctx context.Context, destination string) (backup.Receipt, error) {
		return s.exportBackup(ctx, destination, cfg.ids, backup.SharedSettings{Config: cfg.data, Mappings: mappings})
	}
}

func (s *projectStorage) exportBackup(ctx context.Context, destination string, ids []string, settings backup.SharedSettings) (receipt backup.Receipt, err error) {
	if err := ctx.Err(); err != nil {
		return backup.Receipt{}, err
	}
	order := make([]int, len(ids))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int { return strings.Compare(ids[a], ids[b]) })
	volumes := []backup.SharedVolume{backupVolume(s.primary.member)}
	if s.additional != nil {
		volumes = append(volumes, backupVolume(s.additional.member))
	}
	pins := make([]projectBackupView, 0, len(order)*len(volumes))
	defer func() {
		for _, pin := range pins {
			err = errors.Join(err, pin.view.close())
			pin.owner.signalMaintenance()
		}
		if err != nil {
			receipt = backup.Receipt{}
		}
	}()

	// Holding this lock stops only WAL appends. Maintenance may replace an
	// authority, but cannot change its committed ordinal while the cut is
	// taken. Each pin owns the generation and matching suffix.
	s.capture.Lock()
	err = func() error {
		defer s.capture.Unlock()
		for _, i := range order {
			project := s.projects[i]
			owners := []*retained{project.active}
			if project.original != nil {
				owners = []*retained{project.original, project.active}
			}
			for _, owner := range owners {
				view, err := owner.pin(ctx)
				if err != nil {
					return fmt.Errorf("capture project %q: %w", ids[i], err)
				}
				pins = append(pins, projectBackupView{owner, view})
			}
		}
		return nil
	}()
	if err != nil {
		return backup.Receipt{}, err
	}

	projects := make([]backup.SharedProject, 0, len(order))
	for n, i := range order {
		project := backup.SharedProject{ID: ids[i]}
		for _, pin := range pins[n*len(volumes) : (n+1)*len(volumes)] {
			if err := prepareBackupCapture(ctx, pin.view); err != nil {
				return backup.Receipt{}, fmt.Errorf("prepare backup project %q: %w", ids[i], err)
			}
			project.Views = append(project.Views, backupRecoveryView{&pin.view.recoveryView})
		}
		projects = append(projects, project)
	}
	return backup.ExportShared(ctx, destination, volumes, projects, settings, wal.MaxTailBytes)
}

func backupVolume(m volumeMember) backup.SharedVolume {
	return backup.SharedVolume{Path: m.Path, Filesystem: m.Identity.Filesystem, Inode: m.Identity.Inode}
}
