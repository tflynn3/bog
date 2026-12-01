//go:build linux

package main

import (
	"fmt"

	"bog/internal/ingest"
)

// loadProjectProjectors compiles mappings before any project storage is opened.
// Diagnostics identify the project without exposing private configuration values.
func loadProjectProjectors(cfg projectConfig) (map[string]*ingest.EventProjector, map[string][]byte, error) {
	mappings := make(map[string][]byte)
	projectors := make(map[string]*ingest.EventProjector, len(cfg.ids))
	for _, id := range cfg.ids {
		if path := cfg.options[id].OCSFMappings; path != "" {
			data, err := readOCSFMappings(path)
			if err != nil {
				return nil, nil, fmt.Errorf("project %q: invalid OCSF mappings", id)
			}
			projector, err := ingest.CompileEventMappings(data)
			if err != nil {
				return nil, nil, fmt.Errorf("project %q: invalid OCSF mappings", id)
			}
			projectors[id] = projector
			mappings[id] = data
		}
	}
	return projectors, mappings, nil
}
