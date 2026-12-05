package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"runtime/debug"
	"runtime/trace"
	"syscall"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/wal"
)

type compactionJob struct {
	cutoff      uint64
	delay       time.Duration
	active      bool
	suffixRead  int64
	observedEnd int64
}

var errCompactionUnavailable = errors.New("compaction unavailable")

const maintenanceInterval = 50 * time.Millisecond
const maintenanceIntakeInterval = 10 * time.Millisecond
const maintenanceIdleInterval = 2 * time.Second
const maintenanceBurstGrace = 50 * time.Millisecond
const maintenanceActiveInterval = 100 * time.Millisecond
const maintenanceBulkGrace = 1250 * time.Millisecond
const maintenanceBulkQuiet = 25 * time.Millisecond
const maintenanceWideRefillQuiet = 100 * time.Millisecond
const maintenanceLiveReplayGrace = time.Second

// Small advances reread the remaining suffix. Bound each reread and charge
// its estimated cost to the cooldown before the next advance.
const maintenanceActiveSuffixLimit = 96 << 20
const maintenanceUnorderedSuffixLimit = 160 << 20
const maintenanceSuffixBytesPerSecond = 256 << 20

// idleObservation belongs exclusively to the maintenance worker.
type idleObservation struct {
	ordinal         uint64
	headSince       time.Time
	since           time.Time
	thresholdSince  time.Time
	bulkSince       time.Time
	wideBulk        bool
	liveReplayUntil time.Time
	lastActive      time.Time
	activeCooldown  time.Duration
	activeReadEnd   int64
	activeReadSize  int64
}

// Keep the bulk grace across smaller commit groups in the same refill. A
// short advance here can copy most of the WAL only to pack it on the next
// pass. A quiet head or capacity pressure ends the grace immediately.
func (o *idleObservation) deferBulk(now time.Time, active, bulk, pressure bool) bool {
	if !active || pressure {
		o.bulkSince = time.Time{}
		return false
	}
	if bulk && o.bulkSince.IsZero() {
		o.bulkSince = now
	}
	return !o.bulkSince.IsZero() && now.Sub(o.bulkSince) < maintenanceBulkGrace
}

// Packing and live replay both stream the durable suffix. Give a subscriber
// catching up after overflow a short head start on a quiet WAL. Keep the
// original deadline across new commits, and bypass it for an already settled
// head, including one held stable by a stalled upload.
func (o *idleObservation) deferLiveReplay(now time.Time, pending bool) bool {
	if !pending {
		o.liveReplayUntil = time.Time{}
		return false
	}
	if o.liveReplayUntil.IsZero() {
		o.liveReplayUntil = o.headSince.Add(maintenanceLiveReplayGrace)
	}
	return now.Before(o.liveReplayUntil)
}

// Give active writers a bounded period to clear an ordered burst before
// starting an automatic checkpoint. Large tails bypass the grace.
func (o *idleObservation) thresholdDue(now time.Time, threshold, deferForBurst bool) bool {
	if !threshold {
		o.thresholdSince = time.Time{}
		return false
	}
	if !deferForBurst {
		return true
	}
	if o.thresholdSince.IsZero() {
		o.thresholdSince = now
	}
	return now.Sub(o.thresholdSince) >= maintenanceBurstGrace
}

func (o *idleObservation) due(now time.Time, ordinal, covered uint64, threshold, pending bool) bool {
	if ordinal <= covered {
		o.ordinal, o.headSince, o.since, o.thresholdSince = 0, time.Time{}, time.Time{}, time.Time{}
		return false
	}
	if o.headSince.IsZero() || o.ordinal != ordinal {
		o.ordinal, o.headSince, o.since = ordinal, now, now
	}
	if pending || o.since.IsZero() {
		o.since = now
	}
	return threshold || now.Sub(o.since) >= maintenanceIdleInterval
}

func (o *idleObservation) activeBytes(now time.Time, covered, end, physical int64, frames int, unordered bool) int64 {
	if physical < wal.TailRebaseBytes && frames < wal.MaxLiveFrames*3/4 &&
		end-o.activeReadEnd < o.activeReadSize {
		// A small advance mostly verifies surviving bytes. Wait until
		// more bytes are new than were read on the last attempt.
		return 0
	}
	return activeCheckpointBytes(end-covered, physical, frames, now.Sub(o.lastActive), o.activeCooldown, unordered)
}

func (s *retained) signalMaintenance() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// A released query pin can unblock reclamation of a retired generation.
// Avoid waking the maintenance worker for ordinary pages when there is
// nothing retired; publication schedules its own maintenance pass.
func (s *retained) signalPinRelease() {
	s.mu.Lock()
	retired := len(s.retired) != 0
	s.mu.Unlock()
	if retired {
		s.signalMaintenance()
	}
}

func (s *retained) startMaintenance(manual bool) {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.auto = !manual
	go func() {
		defer close(s.done)
		if s.bulkHeapLimit != 0 {
			defer debug.SetMemoryLimit(defaultHeapLimit)
		}
		var idle idleObservation
		interval := maintenanceInterval
		if !manual && s.policy.archives {
			interval = maintenanceIntakeInterval
		}
		ticker := time.NewTicker(interval)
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
	started := time.Now()
	err := s.compact(ctx, job)
	if job.active {
		// A discarded attempt also spent time reading or staging the tail.
		// Pace the next attempt while capacity still allows it.
		idle.lastActive = started
		readCost := time.Duration(job.suffixRead) * time.Second / maintenanceSuffixBytesPerSecond
		idle.activeCooldown = readCost
		idle.activeReadEnd, idle.activeReadSize = job.observedEnd, job.suffixRead
	}
	s.mu.Lock()
	if s.requested == job.cutoff {
		s.running = false
		s.failed = err
	}
	selected := s.current.Boundary.NextOrdinal
	s.mu.Unlock()
	if err == nil {
		if job.active {
			// Carry the durable head's age across a partial selection.
			// Its suffix may have stopped moving while we were packing.
			idle.since, idle.thresholdSince = time.Time{}, time.Time{}
		} else {
			*idle = idleObservation{}
		}
		s.signalMaintenance()
		return true
	}
	if trace.IsEnabled() {
		stage := "checkpoint.selection-failed"
		if selected >= job.cutoff {
			stage = "checkpoint.cleanup-failed"
		}
		trace.Logf(ctx, stage, "cutoff=%d selected=%d error=%v", job.cutoff, selected, err)
	}
	if errors.Is(err, wal.ErrUncertain) {
		s.fatal <- fmt.Errorf("retained authority requires recovery: %w", err)
		return false
	}
	if ctx.Err() == nil && !errors.Is(err, wal.ErrReplacementStale) && !errors.Is(err, wal.ErrReplacementDelta) {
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
	c, intake, err := s.wal.CaptureForCheckpoint(ctx)
	if err != nil {
		if trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.capture-failed", "covered=%d error=%v", s.current.Boundary.NextOrdinal, err)
		}
		return compactionJob{}
	}
	endOrdinal := c.NextOrdinal()
	cutoff := endOrdinal
	now := intake.At
	covered, coveredOrdinal := s.current.Boundary.CoveredOffset, s.current.Boundary.NextOrdinal
	physical := c.TailBytes()
	frames := c.FrameCount()
	pressure := physical >= wal.TailRebaseBytes || frames >= wal.MaxLiveFrames*3/4
	last := intake.LastCommit
	initial := s.manifest == ordinaryManifest
	initialBulk := initial && (intake.Bulk || !idle.bulkSince.IsZero())
	// Keep the wide quiet window for this cutover as the WAL's observed
	// writer cohort shrinks between commit groups or during a retry.
	idle.wideBulk = initial && (idle.wideBulk || initialBulk && intake.WriterPeak >= standaloneIngestRequests/2)
	wideRefill := idle.wideBulk
	quietInterval := maintenanceInterval
	if s.policy.archives {
		switch {
		case wideRefill:
			quietInterval = maintenanceWideRefillQuiet
		case initialBulk:
			quietInterval = maintenanceBulkQuiet
		default:
			quietInterval = maintenanceIntakeInterval
		}
	}
	recentCommit := last.State == wal.CommitDurable && now.Sub(last.At) < quietInterval
	active := intake.Pending || recentCommit
	unordered := !c.Ordered()
	deferForBurst := active && !unordered && !pressure &&
		c.CommittedEnd()-covered < 2*checkpointBytes && frames < checkpointFrames
	// Keep small time-seekable tails together while serving interactive
	// searches. Packing and successor validation then run less often
	// between paced ingest waves. Idle and rebase still apply.
	interactive := s.policy.archives && s.wal.RecentRawQuery()
	thresholdReached := pressure || checkpointDue(c, covered, interactive)
	threshold := idle.thresholdDue(now, thresholdReached, deferForBurst)
	due := idle.due(now, cutoff, coveredOrdinal, threshold, intake.Pending)
	reason := "below-threshold"
	if thresholdReached && !threshold {
		reason = "ordered-burst"
	}
	if s.policy.archives && endOrdinal > coveredOrdinal {
		// An admitted body or a stalled commit cannot keep a stable
		// durable head in the active-read cooldown indefinitely. Seal the
		// complete observed prefix. Selection will still catch up any
		// commits made while we build it.
		headAge := now.Sub(idle.headSince)
		// A wide refill can pause across several ticks at a sync barrier.
		// Use durable head progress to distinguish that gap from a stall,
		// even when a handler remains admitted after the final commit.
		settled := headAge >= maintenanceIdleInterval ||
			wideRefill && !pressure && headAge >= maintenanceWideRefillQuiet
		finishedBulk := initialBulk && !active
		if settled || finishedBulk {
			active, due = false, true
		}
		// The initial cutover must copy the surviving WAL. An installed
		// generation can reuse its tail and select a short advance under
		// the active suffix budget while writers refill.
		deferring := idle.deferBulk(now, active && initial, intake.Bulk, pressure)
		// During a wide initial refill, keep collecting durable whole
		// frames after the normal grace while groups are still making
		// progress. An early cutover copies the large surviving suffix
		// and can leave it queued for a second packing pass. Pressure
		// and a settled head still bypass this deferral.
		initialRefill := wideRefill && headAge < maintenanceWideRefillQuiet
		if active && !pressure && (deferring || initialRefill || !intake.Pending) {
			due = false
			switch {
			case deferring:
				reason = "bulk-refill"
			case initialRefill:
				reason = "initial-wide-refill"
			default:
				reason = "recent-commit"
			}
		}
		if due && !active && !pressure {
			first := idle.liveReplayUntil.IsZero()
			if idle.deferLiveReplay(now, s.wal.LiveReplayPending()) {
				if first && trace.IsEnabled() {
					trace.Logf(ctx, "checkpoint.live-replay-grace", "covered=%d committed=%d remaining-ns=%d",
						coveredOrdinal, endOrdinal, idle.liveReplayUntil.Sub(now).Nanoseconds())
				}
				due = false
				reason = "live-replay"
			}
		}
	}
	var suffixRead int64
	end := c.CommittedEnd()
	if due && threshold && active {
		size := idle.activeBytes(now, covered, end, physical, frames, unordered)
		due = size > 0
		reason = "active-suffix-budget"
		if due {
			cutoff = c.CheckpointOrdinal(covered, covered+size)
			if cutoff == endOrdinal && !initial && !pressure {
				// Keep one captured frame for an active advance. This
				// lets the owner reuse the inode for new commits while
				// packing, and gives the idle pass a boundary to retire
				// the physical prefix even if intake stops now.
				if beforeHead := c.PreviousFrameOrdinal(); beforeHead > coveredOrdinal {
					cutoff = beforeHead
				}
			}
			// Charge the surviving captured extent after rounding the
			// cutoff to a whole frame.
			offset, ok := c.Cutoff(cutoff)
			if ok {
				suffixRead = end - offset
			}
		}
	}
	if err := c.Release(); err != nil {
		if trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.capture-release-failed", "covered=%d committed=%d error=%v", coveredOrdinal, endOrdinal, err)
		}
		log.Printf("release WAL maintenance observation: %v", err)
	}
	s.updateIntakeHeapLimit(intake, due)
	if !due {
		if endOrdinal > coveredOrdinal && trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.deferred", "reason=%s covered=%d committed=%d bytes=%d frames=%d pending=%t bulk=%t active=%t pressure=%t writers=%d head-age-ns=%d",
				reason, coveredOrdinal, endOrdinal, end-covered, frames, intake.Pending, intake.Bulk, active, pressure, intake.WriterPeak, now.Sub(idle.headSince).Nanoseconds())
		}
		return compactionJob{}
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.requested", "covered=%d cutoff=%d committed=%d pending=%t bulk=%t active=%t",
			coveredOrdinal, cutoff, endOrdinal, intake.Pending, intake.Bulk, active)
	}
	s.running, s.requested = true, cutoff
	return compactionJob{cutoff: cutoff, active: cutoff < endOrdinal, suffixRead: suffixRead, observedEnd: end}
}

func (s *retained) updateIntakeHeapLimit(intake wal.CheckpointIntake, packing bool) {
	if s.bulkHeapLimit == 0 {
		return
	}
	// Repeated collections compete with wide refills for CPU while
	// request bodies, private postings and live deliveries overlap.
	// Restore the usual target before packing or once the refill ends.
	limit := int64(defaultHeapLimit)
	if !packing && intake.Bulk && intake.WriterPeak >= standaloneIngestRequests/2 {
		limit = s.bulkHeapLimit
	}
	if debug.SetMemoryLimit(-1) != limit {
		debug.SetMemoryLimit(limit)
	}
}

func activeCheckpointBytes(suffix, physical int64, frames int, sinceLast, cooldown time.Duration, unordered bool) int64 {
	if frames >= wal.MaxLiveFrames*3/4 {
		return suffix
	}
	// A reused inode still charges its covered bytes. At the WAL's
	// rebase watermark, cover enough new bytes to bring the copied suffix
	// below half capacity without waiting to pack the entire captured tail.
	if physical >= wal.TailRebaseBytes {
		return min(suffix, max(2<<20, suffix-wal.MaxTailBytes/2))
	}
	size := min(suffix, max(1<<20, min(2<<20, (suffix-2*checkpointBytes)/16)))
	readLimit := int64(maintenanceActiveSuffixLimit)
	if unordered {
		// Select short advances while writers refill an unordered tail.
		// Larger chunks spend longer packing and building indexes before
		// they can free any search work. Grow the chunk when the suffix
		// left to verify would exceed its read budget.
		readLimit = maintenanceUnorderedSuffixLimit
		size = min(suffix, max(unorderedCheckpointBytes, suffix-readLimit))
	}
	if suffix-size > readLimit {
		// Defer low-yield rereads once the backlog warrants packing a
		// substantial range at rebase or when intake is idle.
		return 0
	}
	// Time spent packing and verifying counts toward the cooldown. A
	// moving estimate of the next suffix can outpace elapsed intake.
	if sinceLast < max(maintenanceActiveInterval, cooldown) {
		return 0
	}
	return size
}

// An unordered suffix can require a full re-scan for each certified page.
// Move it into seekable history sooner to bound repeated WAL decoding.
func checkpointDue(c *wal.Capture, covered int64, interactive bool) bool {
	byteLimit := int64(checkpointBytes)
	switch {
	case interactive:
		byteLimit *= 2
	case !c.Ordered():
		byteLimit = unorderedCheckpointBytes
	}
	return c.CommittedEnd()-covered >= byteLimit || c.FrameCount() >= checkpointFrames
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
	if !drained(retired[0].generation.Drained) || !drained(retired[0].tail.Drained) {
		return nil
	}
	defer trace.StartRegion(ctx, "checkpoint.reclaim").End()
	if err := s.catalog.ReclaimSelected(ctx, s.dir, current); err != nil {
		return err
	}
	// The catalog handles all eligible segment retirements in one pass.
	// Prune their sidecars before removing any retirement entries so a failed
	// prune can be retried even if the catalog has no segments left to reclaim.
	if err := s.pruneEventIndexes(ctx); err != nil {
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
		if trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.retired", "tail=%s pins=%d", old.tail.Name, len(retired))
		}
	}
	return nil
}

func (s *retained) pruneEventIndexes(ctx context.Context) error {
	if s.policy.ocsfDisabled {
		return history.PruneArchiveIndexes(ctx, s.dir, false)
	}
	return errors.Join(history.PruneArchiveIndexes(ctx, s.dir, true), s.catalog.PruneMappingEvents(ctx, s.dir))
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
