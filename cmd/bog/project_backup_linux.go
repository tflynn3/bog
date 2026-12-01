//go:build linux

package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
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

	// Hold off appends and mapping publication while taking the cut. Each
	// pin owns the generation and matching suffix even if maintenance
	// replaces an authority without changing its committed ordinal.
	settings.Mappings = maps.Clone(settings.Mappings)
	if settings.Mappings == nil {
		settings.Mappings = make(map[string][]byte)
	}
	var runtimeMappings []string
	s.capture.Lock()
	err = func() error {
		defer s.capture.Unlock()
		for _, i := range order {
			project := s.projects[i]
			if project.mapping.active != nil {
				settings.Mappings[ids[i]] = project.mapping.active
				runtimeMappings = append(runtimeMappings, ids[i])
			}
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
	settings.Config, err = backupMappingConfig(settings.Config, runtimeMappings)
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

func backupMappingConfig(data []byte, runtimeMappings []string) ([]byte, error) {
	if len(runtimeMappings) == 0 {
		return data, nil
	}
	file, err := decodeProjectConfig(data)
	if err != nil {
		return nil, err
	}
	if file.Options == nil {
		file.Options = make(map[string]projectOptions)
	}
	changed := false
	for _, id := range runtimeMappings {
		options := file.Options[id]
		if options.OCSFMappings == "" {
			options.OCSFMappings = restoredMappings + "/" + id + ".json"
			file.Options[id] = options
			changed = true
		}
	}
	if !changed {
		return data, nil
	}
	return json.Marshal(file, json.Deterministic(true))
}

func backupVolume(m volumeMember) backup.SharedVolume {
	return backup.SharedVolume{Path: m.Path, Filesystem: m.Identity.Filesystem, Inode: m.Identity.Inode}
}
