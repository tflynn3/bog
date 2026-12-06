package main

import (
	"encoding/json"
	"net/http"
)

type checkpointStatus struct {
	Rows               uint64 `json:"rows"`
	ArchivedRows       uint64 `json:"archived_rows"`
	ArchiveCount       uint64 `json:"archive_count"`
	OldestArchiveID    string `json:"oldest_archive_id"`
	DictionaryRows     uint64 `json:"dictionary_rows"`
	PackedRows         uint64 `json:"packed_rows"`
	OrdinaryWALRetired bool   `json:"ordinary_wal_retired"`
	DecodedBytes       uint64 `json:"decoded_bytes"`
	StoredBytes        uint64 `json:"stored_bytes"`
}

func (s *retained) checkpointStatus() checkpointStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.current
	if s.policy.archive != nil && s.running && s.requested == g.Boundary.NextOrdinal && len(s.retired) != 0 {
		// Selection already lets queries and writes use the successor.
		// Keep reporting the previous checkpoint while the publisher
		// finishes its local cleanup and releases its predecessor pins.
		g = s.retired[len(s.retired)-1].generation
	}
	return checkpointStatus{
		ArchiveCount:       g.ArchiveCount,
		OldestArchiveID:    g.OldestArchiveID,
		Rows:               g.Boundary.NextOrdinal,
		ArchivedRows:       g.Boundary.NextOrdinal,
		DictionaryRows:     g.DictionaryRows,
		PackedRows:         g.PackedRows,
		OrdinaryWALRetired: s.ordinaryWALRetired,
		DecodedBytes:       g.DecodedBytes,
		StoredBytes:        g.StoredBytes,
	}
}

func (s *retained) checkpointStatusHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	status := s.checkpointStatus()
	response := struct {
		checkpointStatus
		UncompressedBytes uint64 `json:"uncompressed_bytes"`
	}{status, status.DecodedBytes}
	if err := json.NewEncoder(w).Encode(response); err != nil {
		panic(http.ErrAbortHandler)
	}
}
