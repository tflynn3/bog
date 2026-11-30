//go:build linux

package main

import (
	"fmt"

	"bog/internal/ingest"
)

// loadProjectProjectors compiles mappings before any project storage is opened.
// Diagnostics identify the project without exposing private configuration values.
func loadProjectProjectors(cfg projectConfig) (map[string]*ingest.EventProjector, error) {
	projectors := make(map[string]*ingest.EventProjector, len(cfg.ids))
	for _, id := range cfg.ids {
		if path := cfg.options[id].OCSFMappings; path != "" {
			projector, err := loadOCSFMappings(path)
			if err != nil {
				return nil, fmt.Errorf("project %q: invalid OCSF mappings", id)
			}
			projectors[id] = projector
		}
	}
	return projectors, nil
}
