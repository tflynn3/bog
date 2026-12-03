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
	return checkpointStatus{
		ArchiveCount:       s.current.ArchiveCount,
		OldestArchiveID:    s.current.OldestArchiveID,
		Rows:               s.current.Boundary.NextOrdinal,
		ArchivedRows:       s.current.Boundary.NextOrdinal,
		DictionaryRows:     s.current.DictionaryRows,
		PackedRows:         s.current.PackedRows,
		OrdinaryWALRetired: s.ordinaryWALRetired,
		DecodedBytes:       s.current.DecodedBytes,
		StoredBytes:        s.current.StoredBytes,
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
