package main

import (
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"slices"

	"bog/internal/backup"
	"bog/internal/ingest"
)

const sharedUpgradeReceiptVersion = 1

type upgradeReceipt struct {
	Version int `json:"version"`
	backup.Receipt
	SourceVolumes  []backup.SharedVolume `json:"source_volumes"`
	SettingsSHA256 string                `json:"settings_sha256"`
}

// upgradeSettingsDigest takes validated project configuration and the effective
// projectors. Startup can use the same digest with projectors resolved from
// applied selections and configured defaults under the normal precedence.
func upgradeSettingsDigest(config []byte, projectors map[string]*ingest.EventProjector) (string, error) {
	file, err := decodeProjectConfig(config)
	if err != nil {
		return "", err
	}
	slices.Sort(file.Projects)
	for _, account := range file.Accounts {
		for _, grant := range account.Grants {
			slices.Sort(grant)
		}
	}
	options := make(map[string]projectOptions, len(file.Projects))
	mappings := make(map[string]string, len(file.Projects))
	for _, id := range file.Projects {
		option := file.Options[id]
		option.OCSFMappings = ""
		options[id] = option
		mappings[id] = fmt.Sprintf("%x", projectors[id].MappingIdentity())
	}
	file.Options = options
	settings := struct {
		Config   projectConfigFile `json:"config"`
		Mappings map[string]string `json:"mappings"`
	}{Config: file, Mappings: mappings}
	data, err := json.Marshal(settings, json.Deterministic(true))
	if err != nil {
		return "", fmt.Errorf("encode upgrade settings: %w", err)
	}
	sum := sha256.Sum256(append([]byte("bog/shared-upgrade-settings/v1\n"), data...))
	return fmt.Sprintf("%x", sum), nil
}
