package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/store"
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
	defer func() { err = errors.Join(err, view.close()) }()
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
	var selected bool
	var closeErr error
	published, err := s.publisher.PublishPreparedRecoveryView(ctx, view, cutoff, job.cutoff,
		func(ctx context.Context, generation [32]byte) error {
			point := checkpoint.RecoveryPoint{
				Generation: generation, CoveredOffset: cutoff, NextOrdinal: job.cutoff,
				CommittedEnd: view.tail.CommittedEnd(), CommittedOrdinal: view.tail.NextOrdinal(),
			}
			var selectErr error
			selected, selectErr = s.prepareCheckpoint(ctx, ticket, point, sequence, predecessor, selectAt, view.tail, job.active)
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

func (v *retainedView) ScanCheckpointPrefix(ctx context.Context, cutoff int64, ordinal uint64, visit func(uint64, []store.Row) error) ([32]byte, error) {
	return v.tail.ScanCheckpointPrefix(ctx, v.point.CoveredOffset, cutoff, v.point.NextOrdinal, ordinal, visit)
}

func (v *retainedView) VerifyCheckpointPredecessor(ctx context.Context, dir *os.File, id [32]byte, manifest *checkpoint.Manifest) error {
	return v.reader.VerifyCheckpointPredecessor(ctx, dir, id, manifest)
}

func (s *retained) prepareCheckpoint(ctx context.Context, ticket *history.Replacement, point checkpoint.RecoveryPoint,
	sequence uint64, predecessor string, selectAt time.Time, capture *wal.Capture, active bool,
) (selected bool, err error) {
	a := wal.Authority{
		Sequence: sequence, Generation: hex.EncodeToString(point.Generation[:]), CoveredOffset: point.CoveredOffset,
		NextOrdinal: point.NextOrdinal, CommittedEnd: point.CommittedEnd, CommittedOrdinal: point.CommittedOrdinal,
	}
	prepare := func(ctx context.Context) (*wal.PreparedReplacement, error) {
		defer trace.StartRegion(ctx, "checkpoint.prepare-suffix").End()
		return s.wal.PrepareCapturedReplacement(ctx, a, predecessor, capture, active)
	}
	var prepared *wal.PreparedReplacement
	defer func() {
		if prepared != nil {
			err = errors.Join(err, prepared.Close())
		}
	}()
	if predecessor != "" && point.CommittedEnd-point.CoveredOffset >= 8<<20 && runtime.GOMAXPROCS(0) >= 4 {
		// Copy while the catalog verifies the installed segments and
		// builds derived indexes. Join the copy before settling intent,
		// including when the catalog refuses the generation.
		type copyResult struct {
			prepared *wal.PreparedReplacement
			err      error
		}
		copyCtx, cancel := context.WithCancel(ctx)
		done := make(chan copyResult, 1)
		copySuffix := prepare
		go func() {
			replacement, err := copySuffix(copyCtx)
			done <- copyResult{replacement, err}
		}()
		joined := false
		defer func() {
			cancel()
			if !joined {
				result := <-done
				prepared = result.prepared
				err = errors.Join(err, result.err)
			}
		}()
		prepare = func(context.Context) (*wal.PreparedReplacement, error) {
			result := <-done
			joined = true
			return result.prepared, result.err
		}
	}

	err = ticket.WithPreparedSuccessor(ctx, s.dir, point.Generation, func(pin func() error, install func() history.Generation) error {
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
		if predecessor != "" {
			pinWait := trace.StartRegion(ctx, "checkpoint.pin-successor")
			err := pin()
			pinWait.End()
			if err != nil {
				return err
			}
			pin = nil
		}
		var err error
		prepared, err = prepare(ctx)
		if err != nil {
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
	s.running, s.failed = false, nil
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.selected", "rows=%d retired_pins=%d", point.NextOrdinal, len(s.retired))
	}
	return true, err
}
