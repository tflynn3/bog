package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"syscall"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
	"bog/internal/wal"
)

type compactionJob struct {
	cutoff uint64
	delay  time.Duration
}

var errCompactionUnavailable = errors.New("compaction unavailable")

const maintenanceInterval = 250 * time.Millisecond
const maintenanceIdleInterval = 2 * time.Second

// idleObservation belongs exclusively to the maintenance worker.
type idleObservation struct {
	ordinal uint64
	since   time.Time
}

func (o *idleObservation) due(now time.Time, ordinal, covered uint64, threshold bool) bool {
	if ordinal <= covered {
		*o = idleObservation{}
		return false
	}
	if o.since.IsZero() || o.ordinal != ordinal {
		o.ordinal, o.since = ordinal, now
	}
	return threshold || now.Sub(o.since) >= maintenanceIdleInterval
}

func (s *retained) Append(payload []byte, rows []store.Row) error {
	return s.AppendContext(context.Background(), payload, rows)
}

func (s *retained) AppendContext(ctx context.Context, payload []byte, rows []store.Row) error {
	return s.appendContext(ctx, payload, rows, nil)
}

func (s *retained) appendContext(ctx context.Context, payload []byte, rows []store.Row, capture *sync.RWMutex) error {
	if s.historical {
		return errors.New("historical data directory is frozen")
	}
	if !s.EventIndexReady() {
		return syscall.ENOSPC
	}
	deadline := time.Now().Add(time.Second)
	var retry *time.Timer
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.progressMu.Lock()
		progress := s.progress
		s.progressMu.Unlock()
		if capture != nil {
			capture.RLock()
		}
		err := ctx.Err()
		if err == nil {
			err = s.wal.Append(payload, rows)
		}
		if capture != nil {
			capture.RUnlock()
		}
		// The maintenance tick handles normal threshold and idle checkpoints.
		// Wake immediately when an append is blocked on capacity.
		if !errors.Is(err, wal.ErrCapacity) || !s.auto || s.stopping.Load() {
			return err
		}
		// Capacity refusal precedes all WAL writes. Let an admitted batch
		// wait briefly for checkpoint selection to free tail capacity.
		s.signalMaintenance()
		if retry == nil {
			retry = time.NewTimer(time.Until(deadline))
		}
		select {
		case <-progress:
			if !time.Now().Before(deadline) {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return err
		case <-retry.C:
			return err
		}
	}
}

func (s *retained) LastCommitOutcome() wal.CommitOutcome { return s.wal.LastCommitOutcome() }

func (s *retained) signalMaintenance() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *retained) startMaintenance(manual bool) {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.auto = !manual
	go func() {
		defer close(s.done)
		var idle idleObservation
		ticker := time.NewTicker(maintenanceInterval)
		defer ticker.Stop()
		for ctx.Err() == nil {
			tick := false
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			case <-ticker.C:
				tick = true
			}
			if ctx.Err() != nil {
				return
			}
			if !s.maintain(ctx, manual, tick, ticker, &idle) {
				return
			}
		}
	}()
}

// Maintenance and mapping builds share ownership of the raw generation and
// tail layout. The gate does not cover ingestion or query capture.
func (s *retained) maintain(ctx context.Context, manual, tick bool, ticker *time.Ticker, idle *idleObservation) bool {
	s.maintenance.Lock()
	defer s.maintenance.Unlock()
	if ctx.Err() != nil {
		return false
	}
	recovering := !s.EventIndexReady()
	if !tick && (s.startupPin || recovering) {
		return true
	}
	if recovering && !s.historical {
		var fs syscall.Statfs_t
		// Storage keeps dir open until the maintenance worker drains.
		if err := syscall.Fstatfs(int(s.dir.Fd()), &fs); err != nil {
			s.fatal <- fmt.Errorf("stat filesystem for event index recovery: %w", err)
			return false
		}
		if fs.Bavail <= 2 {
			// Pin promotion and the event spool both allocate blocks.
			// Keep the lock-backed pin until there's room to retry.
			return true
		}
	}
	if s.startupPin {
		promoted, err := s.catalog.PromoteStartupPin(ctx)
		if err != nil {
			if err != ctx.Err() {
				s.fatal <- fmt.Errorf("promote startup history pin: %w", err)
			}
			return false
		}
		if !promoted && !s.historical {
			return true
		}
		s.startupPin = !promoted
	}
	if !s.startupPin && len(s.startupRetired) != 0 {
		if err := s.reclaimStartup(ctx); err != nil {
			if errors.Is(err, syscall.EWOULDBLOCK) {
				return true
			}
			if err != ctx.Err() {
				s.fatal <- fmt.Errorf("reclaim startup history: %w", err)
			}
			return false
		}
	}
	if err := s.reclaim(ctx); err != nil && ctx.Err() == nil && !(s.historical && errors.Is(err, syscall.EWOULDBLOCK)) {
		log.Printf("reclaim retained history: %v", err)
	}
	if recovering {
		switch err := s.rebuildEventIndex(ctx); {
		case err == nil:
		case err == ctx.Err():
			return false
		case errors.Is(err, wal.ErrEventIndexNoSpace):
			// Space may still be exhausted. Wait a full interval even
			// if a tick arrived while building the discarded spool.
			ticker.Reset(maintenanceInterval)
		default:
			s.fatal <- fmt.Errorf("rebuild WAL event index: %w", err)
			return false
		}
	}
	job := s.nextCompaction(ctx, manual, idle)
	if job.cutoff == 0 {
		return true
	}
	err := s.compact(ctx, job)
	s.mu.Lock()
	if s.requested == job.cutoff {
		s.running = false
		s.failed = err
	}
	s.mu.Unlock()
	if err == nil {
		s.progressMu.Lock()
		close(s.progress)
		s.progress = make(chan struct{})
		s.progressMu.Unlock()
		s.signalMaintenance()
		return true
	}
	if errors.Is(err, wal.ErrUncertain) {
		s.fatal <- fmt.Errorf("retained authority requires recovery: %w", err)
		return false
	}
	if ctx.Err() == nil {
		log.Printf("advance retained history: %v", err)
	}
	return true
}

func (s *retained) nextCompaction(ctx context.Context, manual bool, idle *idleObservation) compactionJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.historical || !s.EventIndexReady() || s.stopping.Load() {
		return compactionJob{}
	}
	if s.pending.cutoff != 0 {
		job := s.pending
		s.pending = compactionJob{}
		return job
	}
	if manual {
		return compactionJob{}
	}
	c, err := s.wal.Capture(ctx)
	if err != nil {
		return compactionJob{}
	}
	cutoff := c.NextOrdinal()
	due := idle.due(time.Now(), cutoff, s.current.Boundary.NextOrdinal, checkpointDue(c, s.current.Boundary.CoveredOffset))
	if err := c.Release(); err != nil {
		log.Printf("release WAL maintenance observation: %v", err)
	}
	if !due {
		return compactionJob{}
	}
	s.running, s.requested = true, cutoff
	return compactionJob{cutoff: cutoff}
}

// An unordered suffix can require a full re-scan for each certified page.
// Move it into seekable history sooner to bound repeated WAL decoding.
func checkpointDue(c *wal.Capture, covered int64) bool {
	byteLimit := int64(checkpointBytes)
	if !c.Ordered() {
		byteLimit = unorderedCheckpointBytes
	}
	return c.CommittedEnd()-covered >= byteLimit || c.FrameCount() >= checkpointFrames
}

func (s *retained) compact(ctx context.Context, job compactionJob) (err error) {
	if !s.EventIndexReady() {
		return errCompactionUnavailable
	}
	s.mu.Lock()
	if len(s.retired) >= maxRetired-1 {
		s.mu.Unlock()
		return checkpoint.ErrExhausted
	}
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, view.close()) }()
	cutoff, ok := view.tail.Cutoff(job.cutoff)
	if !ok || job.cutoff <= view.point.NextOrdinal {
		return errors.New("compaction cutoff is outside committed frame boundaries")
	}
	ticket, err := s.catalog.ReserveReplacement(ctx)
	if err != nil {
		return err
	}
	defer ticket.Close()
	if view.name == ordinaryManifest {
		view.point.SuffixSHA256, err = rangeDigest(view.tail, view.point.CoveredOffset, view.point.CommittedEnd)
		if err != nil {
			return err
		}
	}
	var pruneUnselectedIndexes bool
	defer func() {
		if pruneUnselectedIndexes {
			err = errors.Join(err, s.pruneEventIndexes(context.WithoutCancel(ctx)))
		}
	}()
	// Explicit observation schedules small replacements in a bounded window
	// so a status poll and overlapping ingest can observe admitted work.
	selectAt := time.Now().Add(job.delay)
	var tail wal.RetiredTail
	var selected checkpoint.RecoveryPoint
	var closeErr error
	var replacement *wal.Replacement
	locked := false
	defer func() {
		if replacement != nil {
			replacement.Close()
		}
		if locked {
			s.mu.Unlock()
		}
	}()
	published, err := s.publisher.PublishRecoveryView(ctx, &view.recoveryView, cutoff, job.cutoff,
		func(ctx context.Context, point checkpoint.RecoveryPoint) error {
			pruneUnselectedIndexes = true
			if err := view.reader.PrepareEventSuccessor(ctx, point.Generation); err != nil {
				return errors.Join(checkpoint.ErrSelectionUnchanged, err)
			}
			if remaining := time.Until(selectAt); remaining > 0 {
				timer := time.NewTimer(remaining)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return errors.Join(checkpoint.ErrSelectionUnchanged, ctx.Err())
				case <-timer.C:
				}
			}
			s.mu.Lock()
			locked = true
			a := wal.Authority{
				Sequence: s.ordinal + 1, Generation: hex.EncodeToString(point.Generation[:]), CoveredOffset: point.CoveredOffset,
				NextOrdinal: point.NextOrdinal, CommittedEnd: point.CommittedEnd, CommittedOrdinal: point.CommittedOrdinal,
				SuffixSHA256: hex.EncodeToString(point.SuffixSHA256[:]),
			}
			predecessor := ""
			if view.name != ordinaryManifest {
				predecessor = hex.EncodeToString(view.point.Generation[:])
			}
			var err error
			replacement = s.wal.BeginReplacement()
			tail, err = replacement.Select(ctx, a, predecessor)
			if tail.Drained != nil {
				// A populated retired tail means the selection is durable.
				selected, closeErr = point, err
				return nil
			}
			if err == nil {
				return fmt.Errorf("%w: replacement did not return the predecessor", wal.ErrUncertain)
			}
			if errors.Is(err, wal.ErrUncertain) {
				return err
			}
			return errors.Join(checkpoint.ErrSelectionUnchanged, err)
		})
	uncertain := errors.Is(err, wal.ErrUncertain)
	if !uncertain && errors.Is(err, checkpoint.ErrPublicationUncertain) {
		s.cleanupPending = true
	}
	if published == nil {
		if uncertain {
			pruneUnselectedIndexes = false
			s.wal.Fence(err)
		}
		return err
	}
	pruneUnselectedIndexes = false
	old := retiredGeneration{s.current, s.manifest, tail, s.manifest == ordinaryManifest}
	// A durable selector must finish activation even on shutdown.
	activateErr := s.installSelected(context.WithoutCancel(ctx), ticket, selected.Generation)
	if activateErr != nil {
		s.wal.Fence(activateErr)
		return errors.Join(wal.ErrUncertain, err, activateErr, closeErr)
	}
	s.retired = append(s.retired, old)
	s.ordinal++
	s.running, s.failed = false, nil
	return errors.Join(err, closeErr)
}

func drained(ch <-chan struct{}) bool {
	if ch == nil {
		return true
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (s *retained) reclaim(ctx context.Context) error {
	if s.startupPin {
		return nil
	}
	if s.cleanupPending {
		if err := s.finishPublicationCleanup(ctx); err != nil {
			return err
		}
		if err := s.pruneEventIndexes(ctx); err != nil {
			return err
		}
		s.cleanupPending = false
	}
	// Only the maintenance worker mutates retired until it drains, after
	// which shutdown performs the final pass. Status reads under mu.
	s.mu.Lock()
	current, name := s.current.ID, s.manifest
	retired := s.retired
	s.mu.Unlock()
	if len(retired) == 0 || name == ordinaryManifest || ctx.Err() != nil {
		return ctx.Err()
	}
	if err := s.catalog.ReclaimSelected(ctx, s.dir, current); err != nil {
		return err
	}
	for len(retired) > 0 {
		old := retired[0]
		if !drained(old.generation.Drained) || !drained(old.tail.Drained) {
			break
		}
		if err := s.wal.RemoveRetired(old.tail); err != nil {
			return err
		}
		if old.ordinary {
			if err := s.removeRuntimeFile("bog.commit"); err != nil {
				return err
			}
		}
		if old.manifest != "" && old.manifest != name {
			if err := s.removeRuntimeFile(old.manifest); err != nil {
				return err
			}
		}
		if err := s.pruneEventIndexes(ctx); err != nil {
			return err
		}
		if err := s.dir.Sync(); err != nil {
			return err
		}
		retired = retired[1:]
		s.mu.Lock()
		s.retired = retired
		if old.ordinary {
			s.ordinaryWALRetired = true
		}
		s.mu.Unlock()
	}
	return nil
}

func (s *retained) pruneEventIndexes(ctx context.Context) error {
	return errors.Join(history.PruneEventIndexes(ctx, s.dir), s.catalog.PruneMappingEvents(ctx, s.dir))
}

func (s *retained) reclaimStartup(ctx context.Context) error {
	if err := s.reclaimRecoveredGenerations(ctx, s.startupRetired); err != nil {
		return err
	}
	if err := s.pruneEventIndexes(ctx); err != nil {
		return err
	}
	s.startupRetired = nil
	return nil
}

func (s *retained) finishPublicationCleanup(ctx context.Context) (err error) {
	s.mu.Lock()
	view, err := s.pinLocked(ctx)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, view.close()) }()
	if view.name == ordinaryManifest {
		view.point.SuffixSHA256, err = rangeDigest(view.tail, view.point.CoveredOffset, view.point.CommittedEnd)
		if err != nil {
			return err
		}
	}
	return s.publisher.RecoverRecoveryView(ctx, func() (checkpoint.RecoveryView, error) { return &view.recoveryView, nil })
}

func (s *retained) removeRuntimeFile(name string) error {
	f, err := s.wal.ReadArtifact(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.Join(s.root.Remove(name), f.Close())
}

func (s *retained) stopMaintenance() {
	s.stopping.Store(true)
	if s.cancel != nil {
		s.cancel()
	}
}

// close waits for maintenance before releasing the owner lock. A timed-out
// caller retains the storage and owner handles until process exit.
func (s *retained) close(ctx context.Context) error {
	if err := s.drain(ctx); err != nil {
		return err
	}
	return s.wal.Close()
}

func (s *retained) drain(ctx context.Context) error {
	if s.cancel != nil {
		select {
		case <-s.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	active := len(s.views)
	s.mu.Unlock()
	if active != 0 {
		return fmt.Errorf("%d retained captures still active", active)
	}
	var err error
	if !s.startupPin && len(s.startupRetired) != 0 {
		err = s.reclaimStartup(ctx)
	}
	if err == nil {
		err = s.reclaim(ctx)
	}
	if errors.Is(err, checkpoint.ErrPublicationUncertain) || errors.Is(err, syscall.EWOULDBLOCK) {
		// Keep interrupted staging and obsolete files for locked recovery.
		err = nil
	}
	if err := errors.Join(err, s.catalog.Close(), ctx.Err()); err != nil {
		return err
	}
	if !drained(s.current.Drained) {
		select {
		case <-s.current.Drained:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.closeHistoricalEventCache()
}
