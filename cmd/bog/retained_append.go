package main

import (
	"context"
	"errors"
	"runtime/trace"
	"sync"
	"syscall"
	"time"

	"bog/internal/store"
	"bog/internal/wal"
)

func (s *retained) Append(payload []byte, rows []store.Row) error {
	return s.AppendContext(context.Background(), payload, rows)
}

func (s *retained) AppendContext(ctx context.Context, payload []byte, rows []store.Row) error {
	return s.appendContext(ctx, payload, rows, nil)
}

var _ store.ValidatedBatchAppender = (*retained)(nil)

// PrepareIngest accounts for an HTTP handler from body admission through the
// first append attempt, including validation that can fail before any append.
func (s *retained) PrepareIngest() (appendBatch func(context.Context, store.ValidatedBatch) error, release func()) {
	preparation := s.wal.TrackIngestPreparation()
	return func(ctx context.Context, batch store.ValidatedBatch) error {
		return s.appendWithCapacityRetry(ctx, nil, func() error { return preparation.AppendValidatedContext(ctx, batch) })
	}, preparation.Close
}

func (s *retained) AppendValidatedContext(ctx context.Context, batch store.ValidatedBatch) error {
	return s.appendWithCapacityRetry(ctx, nil, func() error { return s.wal.AppendValidatedContext(ctx, batch) })
}

func (s *retained) appendContext(ctx context.Context, payload []byte, rows []store.Row, capture *sync.RWMutex) error {
	return s.appendWithCapacityRetry(ctx, capture, func() error { return s.wal.Append(payload, rows) })
}

func (s *retained) appendWithCapacityRetry(ctx context.Context, capture *sync.RWMutex, appendBatch func() error) error {
	if s.historical {
		return errors.New("historical data directory is frozen")
	}
	if !s.EventIndexReady() {
		trace.Log(ctx, "ingest.refused", "event index recovering")
		return syscall.ENOSPC
	}
	var retry *time.Timer
	var wait *trace.Region
	defer func() {
		if retry != nil {
			retry.Stop()
			wait.End()
		}
	}()
	var deadline time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		progress := s.checkpointProgress()
		if capture != nil {
			capture.RLock()
		}
		err := ctx.Err()
		if err == nil {
			err = appendBatch()
		}
		if capture != nil {
			capture.RUnlock()
		}
		// The maintenance tick handles normal threshold and idle checkpoints.
		// Wake immediately when an append is blocked on capacity.
		if !errors.Is(err, wal.ErrCapacity) || !s.auto || s.stopping.Load() {
			return err
		}
		trace.Log(ctx, "ingest.admission", "WAL tail capacity")
		// Capacity refusal precedes all WAL writes. Let an admitted batch
		// wait briefly for checkpoint selection to free tail capacity.
		s.signalMaintenance()
		if retry == nil {
			waitForCapacity := time.Second
			if s.policy.archives {
				// A large archive build can be in flight when the WAL
				// reaches its hard cap. The admitted handler keeps its
				// existing byte reservation while waiting for selection.
				waitForCapacity = 4 * time.Second
			}
			deadline = time.Now().Add(waitForCapacity)
			retry = time.NewTimer(waitForCapacity)
			wait = trace.StartRegion(ctx, "checkpoint.capacity-wait")
		}
		select {
		case <-progress:
			if !time.Now().Before(deadline) {
				trace.Log(ctx, "ingest.checkpoint-wait", "capacity deadline")
				return err
			}
		case <-ctx.Done():
			trace.Log(ctx, "ingest.checkpoint-wait", "request canceled")
			return ctx.Err()
		case <-s.done:
			trace.Log(ctx, "ingest.checkpoint-wait", "maintenance stopped")
			return err
		case <-retry.C:
			trace.Log(ctx, "ingest.checkpoint-wait", "capacity deadline")
			return err
		}
	}
}

// Snapshot before attempting work that can depend on checkpoint selection.
// The snapshot closes when selection installs both the WAL and the catalog.
func (s *retained) checkpointProgress() <-chan struct{} {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	return s.progress
}

func (s *retained) LastCommitOutcome() wal.CommitOutcome { return s.wal.LastCommitOutcome() }
