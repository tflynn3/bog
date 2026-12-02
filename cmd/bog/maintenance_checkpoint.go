package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime/trace"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/wal"
)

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
	selectAt := time.Now().Add(job.delay)
	predecessor := ""
	if view.name != ordinaryManifest {
		predecessor = hex.EncodeToString(view.point.Generation[:])
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.cutoff", "covered=%d cutoff=%d committed=%d",
			view.point.NextOrdinal, job.cutoff, view.point.CommittedOrdinal)
	}
	var selected bool
	var closeErr error
	published, err := s.publisher.PublishPreparedRecoveryView(ctx, &view.recoveryView, cutoff, job.cutoff,
		func(ctx context.Context, point checkpoint.RecoveryPoint) error {
			selectErr := ticket.WithPreparedSuccessor(ctx, s.dir, point.Generation, func(pin func() error, install func() history.Generation) error {
				var err error
				selected, err = s.selectCheckpoint(ctx, point, sequence, predecessor, selectAt, pin, install)
				return err
			})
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

func (s *retained) selectCheckpoint(ctx context.Context, point checkpoint.RecoveryPoint, sequence uint64,
	predecessor string, selectAt time.Time, pin func() error, install func() history.Generation,
) (_ bool, err error) {
	// Explicit observation schedules small replacements in a bounded window
	// so a status poll and overlapping ingest can observe admitted work.
	if remaining := time.Until(selectAt); remaining > 0 {
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-timer.C:
		}
	}
	a := wal.Authority{
		Sequence: sequence, Generation: hex.EncodeToString(point.Generation[:]), CoveredOffset: point.CoveredOffset,
		NextOrdinal: point.NextOrdinal, CommittedEnd: point.CommittedEnd, CommittedOrdinal: point.CommittedOrdinal,
		SuffixSHA256: hex.EncodeToString(point.SuffixSHA256[:]),
	}
	if predecessor != "" {
		if err := pin(); err != nil {
			return false, err
		}
		pin = nil
	}
	prepared, err := s.wal.PrepareReplacement(ctx, a, predecessor)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, prepared.Close()) }()
	for attempt := 0; ; attempt++ {
		selected, err := s.publishPreparedCheckpoint(ctx, prepared, pin, install, point, sequence)
		if !errors.Is(err, wal.ErrReplacementDelta) || attempt == 2 {
			return selected, err
		}
		if err := prepared.CatchUp(ctx); err != nil {
			return false, err
		}
	}
}

func (s *retained) publishPreparedCheckpoint(ctx context.Context, prepared *wal.PreparedReplacement,
	pin func() error, install func() history.Generation, point checkpoint.RecoveryPoint, sequence uint64,
) (bool, error) {
	replacement := s.wal.BeginReplacement()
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
		trace.Logf(ctx, "checkpoint.selected", "rows=%d", point.NextOrdinal)
	}
	return true, err
}
