package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/wal"
)

func (s *retained) compact(ctx context.Context, job compactionJob) (err error) {
	if trace.IsEnabled() {
		var task *trace.Task
		ctx, task = trace.NewTask(ctx, "checkpoint")
		defer task.End()
	}
	defer trace.StartRegion(ctx, "checkpoint.advance").End()
	if !s.EventIndexReady() {
		return errCompactionUnavailable
	}
	s.mu.Lock()
	if len(s.retired) >= maxRetired-1 {
		s.mu.Unlock()
		return checkpoint.ErrExhausted
	}
	view, err := s.pinLocked(ctx)
	sequence := s.ordinal + 1
	s.mu.Unlock()
	if err != nil {
		return err
	}
	var selected bool
	defer func() {
		err = errors.Join(err, view.close())
		if !selected || s.policy.archive == nil || ctx.Err() != nil {
			return
		}
		// The publisher and this build's pins have drained. Reclaim an
		// eligible predecessor in the same maintenance turn so the first
		// covering status can be used as a local allocation baseline.
		s.mu.Lock()
		ready := s.retiredHeadDrainedLocked()
		s.mu.Unlock()
		if ready || s.cleanupPending {
			err = errors.Join(err, s.reclaim(ctx))
		}
	}()
	cutoff, ok := view.tail.Cutoff(job.cutoff)
	if !ok || job.cutoff <= view.point.NextOrdinal {
		return errors.New("compaction cutoff is outside committed frame boundaries")
	}
	admission := trace.StartRegion(ctx, "checkpoint.reserve-replacement")
	ticket, err := s.catalog.ReserveReplacement(ctx)
	admission.End()
	if err != nil {
		return err
	}
	defer ticket.Close()
	selectAt := time.Now().Add(job.delay)
	predecessor := ""
	if view.name != ordinaryManifest {
		predecessor = hex.EncodeToString(view.point.Generation[:])
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.cutoff", "covered=%d cutoff=%d committed=%d packed_input_bytes=%d rehashed_suffix_bytes=%d",
			view.point.NextOrdinal, job.cutoff, view.point.CommittedOrdinal, cutoff-view.point.CoveredOffset, view.point.CommittedEnd-cutoff)
	}
	boundary := wal.Authority{
		Sequence: sequence, CoveredOffset: cutoff, NextOrdinal: job.cutoff,
		CommittedEnd: view.tail.CommittedEnd(), CommittedOrdinal: view.tail.NextOrdinal(),
	}
	prepareTail := func(ctx context.Context) (*wal.PreparedReplacement, error) {
		defer trace.StartRegion(ctx, "checkpoint.prepare-suffix").End()
		return s.wal.PrepareCapturedReplacement(ctx, boundary, predecessor, view.tail, job.active)
	}
	overlap := boundary.CommittedEnd-cutoff >= 8<<20 && runtime.GOMAXPROCS(0) >= 4
	if overlap {
		// Both workers read the same pinned recovery view and build private
		// outputs. The tail can be verified while checkpoint blocks are packed.
		type result struct {
			tail *wal.PreparedReplacement
			err  error
		}
		copyCtx, cancel := context.WithCancel(ctx)
		done := make(chan result, 1)
		copyTail := prepareTail
		go func() {
			tail, err := copyTail(copyCtx)
			done <- result{tail, err}
		}()
		prepareTail = func(context.Context) (*wal.PreparedReplacement, error) {
			r := <-done
			done = nil
			return r.tail, r.err
		}
		defer func() {
			cancel()
			if done != nil {
				r := <-done
				err = errors.Join(err, r.err)
				if r.tail != nil {
					err = errors.Join(err, r.tail.Close())
				}
			}
		}()
	}
	var closeErr error
	published, err := s.publisher.PublishPreparedRecoveryView(ctx, view, cutoff, job.cutoff,
		func(ctx context.Context, generation checkpoint.PreparedGeneration) error {
			point := checkpoint.RecoveryPoint{
				Generation: generation.ID(), CoveredOffset: cutoff, NextOrdinal: job.cutoff,
				CommittedEnd: view.tail.CommittedEnd(), CommittedOrdinal: view.tail.NextOrdinal(),
			}
			var selectErr error
			selected, selectErr = s.prepareCheckpoint(ctx, ticket, generation, point, sequence, predecessor == "", selectAt, prepareTail)
			if selected {
				closeErr = selectErr
				return nil
			}
			if errors.Is(selectErr, wal.ErrUncertain) {
				s.wal.Fence(selectErr)
				return selectErr
			}
			return errors.Join(checkpoint.ErrSelectionUnchanged, selectErr)
		})
	if !errors.Is(err, wal.ErrUncertain) && errors.Is(err, checkpoint.ErrPublicationUncertain) {
		s.cleanupPending = true
	}
	if published == nil && !errors.Is(err, wal.ErrUncertain) {
		if trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.discarded", "cutoff=%d error=%v", job.cutoff, err)
		}
		// Derived files may have been installed during successor validation.
		if errors.Is(err, checkpoint.ErrSelectionUnchanged) {
			err = errors.Join(err, s.pruneEventIndexes(context.WithoutCancel(ctx)))
		}
	}
	return errors.Join(err, closeErr)
}

func (s *retained) prepareCheckpoint(ctx context.Context, ticket *history.Replacement, generation checkpoint.PreparedGeneration, point checkpoint.RecoveryPoint,
	sequence uint64, first bool, selectAt time.Time, prepareTail func(context.Context) (*wal.PreparedReplacement, error),
) (selected bool, err error) {
	err = ticket.WithPreparedSuccessor(ctx, s.dir, generation, func(pin func() error, install func() history.Generation) (err error) {
		// Explicit observation schedules small replacements in a bounded
		// window so status and overlapping ingest can see admitted work.
		if remaining := time.Until(selectAt); remaining > 0 {
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		if !first {
			pinWait := trace.StartRegion(ctx, "checkpoint.pin-successor")
			err := pin()
			pinWait.End()
			if err != nil {
				return err
			}
			pin = nil
		}
		prepared, err := prepareTail(ctx)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, prepared.Close()) }()
		if err := prepared.BindGeneration(hex.EncodeToString(point.Generation[:])); err != nil {
			return err
		}
		if err := prepared.CatchUp(ctx); err != nil {
			return err
		}
		selected, err = s.selectCheckpoint(ctx, prepared, point, sequence, pin, install)
		return err
	})
	return selected, err
}

func (s *retained) selectCheckpoint(ctx context.Context, prepared *wal.PreparedReplacement, point checkpoint.RecoveryPoint,
	sequence uint64, pin func() error, install func() history.Generation,
) (bool, error) {
	// Catch-up copies only newly committed frames. Allow a few bounded
	// retries so an append group arriving during one sync does not force
	// maintenance to rebuild an otherwise ready generation.
	const maxCatchUps = 4
	for attempt := 0; ; attempt++ {
		selected, err := s.publishPreparedCheckpoint(ctx, prepared, pin, install, point, sequence)
		if !errors.Is(err, wal.ErrReplacementDelta) || attempt == maxCatchUps {
			return selected, err
		}
		if trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.retry", "cutoff=%d attempt=%d reason=%v", point.NextOrdinal, attempt+1, err)
		}
		if err := prepared.CatchUp(ctx); err != nil {
			return false, err
		}
	}
}

func (s *retained) publishPreparedCheckpoint(ctx context.Context, prepared *wal.PreparedReplacement,
	pin func() error, install func() history.Generation, point checkpoint.RecoveryPoint, sequence uint64,
) (bool, error) {
	wait := trace.StartRegion(ctx, "checkpoint.writer-lock-wait")
	replacement := s.wal.BeginReplacement()
	wait.End()
	defer replacement.Close()
	region := trace.StartRegion(ctx, "checkpoint.writer-fence")
	defer region.End()
	tail, err := replacement.SelectPrepared(ctx, prepared, pin, s.mu.Lock)
	if tail.Drained == nil {
		if err == nil {
			err = fmt.Errorf("%w: replacement did not return the predecessor", wal.ErrUncertain)
			s.wal.Fence(err)
		}
		return false, err
	}
	defer s.mu.Unlock()
	old := retiredGeneration{s.current, s.manifest, tail, s.manifest == ordinaryManifest}
	s.current, s.manifest = install(), checkpoint.GenerationManifestName(point.Generation)
	s.retired = append(s.retired, old)
	s.ordinal = sequence
	if s.policy.archive == nil {
		s.running = false
	}
	s.failed = nil
	// Capacity returns at selection. Let admitted writes retry immediately
	// even if closing the preparation or reclaiming retired files takes time.
	s.progressMu.Lock()
	close(s.progress)
	s.progress = make(chan struct{})
	s.progressMu.Unlock()
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.selected", "rows=%d retired_pins=%d", point.NextOrdinal, len(s.retired))
	}
	return true, err
}
