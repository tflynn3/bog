package main

import (
	"encoding/json"
	"log"
	"net/http"
)

type checkpointStatus struct {
	Rows               uint64 `json:"rows"`
	DictionaryRows     uint64 `json:"dictionary_rows"`
	OrdinaryWALRetired bool   `json:"ordinary_wal_retired"`
}

func (s *retained) checkpointStatus() checkpointStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return checkpointStatus{
		Rows: s.current.Boundary.NextOrdinal, DictionaryRows: s.current.DictionaryRows,
		OrdinaryWALRetired: s.ordinaryWALRetired,
	}
}

func (s *retained) checkpointStatusHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(s.checkpointStatus()); err != nil {
		log.Printf("write checkpoint status: %v", err)
	}
}
