package main

import "context"

// rebuildEventIndex runs during startup or on the single maintenance worker.
// Keep admission closed until the WAL has installed the complete index.
func (s *retained) rebuildEventIndex(ctx context.Context) error {
	if err := s.wal.EnableEventSearch(ctx); err != nil {
		return err
	}
	s.eventIndexReady.Store(true)
	return nil
}
