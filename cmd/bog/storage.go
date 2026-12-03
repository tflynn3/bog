package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"

	"bog/internal/backup"
	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/ingest"
	"bog/internal/wal"
)

const (
	ordinaryManifest         = "bog.checkpoint"
	manifestLimit            = checkpoint.MaxManifestBytes
	checkpointBytes          = 16 << 20
	unorderedCheckpointBytes = 4 << 20
	checkpointFrames         = 4096
	maxRetired               = 8
)

type retained struct {
	wal                  *wal.Log
	root                 *os.Root
	dir                  *os.File
	publisher            *checkpoint.Publisher
	catalog              *history.Catalog
	budget               *checkpoint.Budget
	projector            *ingest.EventProjector
	rawLiterals          rawLiteralCache
	historical           bool
	policy               storagePolicy
	eventSpoolRoot       *os.Root
	eventSpoolDir        *os.File
	historicalEventCache *os.File

	// Opens after the WAL publishes its derived postings. Event search, append,
	// and compaction share this gate. Raw captures are available independently.
	eventIndexReady atomic.Bool
	maintenance     sync.Mutex // serializes checkpoint work and runtime mapping builds

	// mu pairs the installed catalog generation with the WAL selector and
	// protects view ownership and maintenance status.
	mu                 sync.Mutex
	current            history.Generation
	ordinaryWALRetired bool
	manifest           string
	views              map[string]*retainedView
	nextID             uint64
	retired            []retiredGeneration
	pending            compactionJob
	requested          uint64
	running            bool
	stopping           atomic.Bool
	failed             error
	ordinal            uint64 // Durable publication sequence.
	wake               chan struct{}
	done               chan struct{}
	fatal              chan error
	cancel             context.CancelFunc
	auto               bool

	progressMu sync.Mutex
	progress   chan struct{}

	// Maintenance owns this flag through drain. The selected view is known,
	// but the publisher still holds staging charges for unfinished cleanup.
	cleanupPending bool

	// Startup hands these to maintenance, then shutdown takes over after
	// maintenance drains. Reclamation needs the publication lock released
	// by a successful pin handoff.
	startupPin     bool
	startupRetired []string
}

type retiredGeneration struct {
	generation history.Generation
	manifest   string
	tail       wal.RetiredTail
	ordinary   bool
}

func openRetained(path string) (*retained, error) {
	return openRetainedChecked(context.Background(), path, nil)
}

// openRetainedChecked runs verification under the same owner lock as
// recovery. The recovered instance is handed directly to the listener.
func openRetainedChecked(ctx context.Context, path string, verify func(*retained) error) (*retained, error) {
	return openRetainedWithProjector(ctx, path, verify, nil)
}

func openRetainedWithProjector(ctx context.Context, path string, verify func(*retained) error, projector *ingest.EventProjector) (*retained, error) {
	return openStandaloneRetained(ctx, path, verify, projector, storagePolicy{archives: true})
}

func openStandaloneRetained(ctx context.Context, path string, verify func(*retained) error, projector *ingest.EventProjector, policy storagePolicy) (_ *retained, err error) {
	owner, err := wal.LockDirectory(path)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	var check func(*os.Root) error
	if verify != nil {
		check = func(root *os.Root) error {
			return fenceVolumeOperation(root, path, "", "upgrade verification")
		}
	}
	return recoverRetainedWithOwner(ctx, owner, retainedBudget(false), check, verify, projector, policy)
}

func recoverRetainedOwner(ctx context.Context, owner *wal.DirectoryOwner, budget *checkpoint.Budget,
	check func(*os.Root) error, verify func(*retained) error, projector *ingest.EventProjector,
) (*retained, error) {
	return recoverRetainedWithOwner(ctx, owner, budget, check, verify, projector, storagePolicy{})
}

func recoverRetainedWithOwner(ctx context.Context, owner *wal.DirectoryOwner, budget *checkpoint.Budget,
	check func(*os.Root) error, verify func(*retained) error, projector *ingest.EventProjector, policy storagePolicy,
) (*retained, error) {
	return recoverRetained(ctx, budget, verify, projector, policy, false, nil, nil, func(recover func(*wal.Log) error) error {
		_, err := owner.Recover(projector, func(w *wal.Log) error {
			root, _ := w.Directory()
			if check != nil {
				if err := check(root); err != nil {
					return err
				}
			}
			if err := requireSingleVolume(root); err != nil {
				return err
			}
			return recover(w)
		})
		return err
	})
}

func retainedBudget(expanded bool) *checkpoint.Budget {
	limits := checkpoint.Limits{
		checkpoint.StagingBytes:      4 << 30,
		checkpoint.ReplayTailBytes:   wal.MaxTailBytes,
		checkpoint.PinnedGenerations: 4,
		checkpoint.LiveCaptures:      73, // 64 paginated captures + 8 concurrent queries + 1 maintenance reader.
	}
	if expanded {
		limits[checkpoint.PinnedGenerations]++ // One immutable historical generation.
		limits[checkpoint.LiveCaptures] *= 2   // One reader per member of a paired capture.
	}
	return checkpoint.NewBudget(limits)
}

func recoverRetained(ctx context.Context, budget *checkpoint.Budget, verify func(*retained) error, projector *ingest.EventProjector,
	policy storagePolicy, historical bool, historicalSpoolRoot *os.Root, historicalSpoolDir *os.File, open func(func(*wal.Log) error) error,
) (_ *retained, err error) {
	s := &retained{
		catalog: history.NewEventCatalogWithProjector(budget, projector), budget: budget, projector: projector, policy: policy,
		historical: historical, eventSpoolRoot: historicalSpoolRoot, eventSpoolDir: historicalSpoolDir,
		views: make(map[string]*retainedView),
		wake:  make(chan struct{}, 1), done: make(chan struct{}), fatal: make(chan error, 1),
		progress: make(chan struct{}),
	}
	if policy.ocsfDisabled {
		s.catalog = history.NewCatalog(budget)
	} else if historicalSpoolRoot != nil {
		s.catalog = history.NewHistoricalEventCatalog(budget, projector, s.openHistoricalEventCache)
	} else if historical {
		// First expansion validates A's raw authority before registering B.
		// Derived indexes can be installed once B is durably registered.
		s.catalog = history.NewCatalog(budget)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.closeHistoricalEventCache())
		}
	}()
	err = open(func(w *wal.Log) error {
		s.wal = w
		s.root, s.dir = w.Directory()
		s.publisher = policy.publisher(s.root, s.dir, budget)
		if err := s.recover(ctx, verify != nil); err != nil {
			return errors.Join(err, s.catalog.Close())
		}
		if verify != nil {
			if err := verify(s); err != nil {
				return errors.Join(err, s.catalog.Close())
			}
		}
		if err := s.pruneEventIndexes(ctx); err != nil {
			return errors.Join(err, s.catalog.Close())
		}
		if !policy.ocsfDisabled && (!historical || historicalSpoolRoot != nil) {
			if err := s.recoverEventIndex(ctx); err != nil {
				return errors.Join(err, s.catalog.Close())
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *retained) recover(ctx context.Context, allowCopy bool) error {
	a, authorityErr := s.wal.ReadAuthority()
	if authorityErr != nil && !errors.Is(authorityErr, os.ErrNotExist) {
		return fmt.Errorf("read retained authority: %w", authorityErr)
	}
	restored, err := s.anyEntries("bog.backup", "bog.wal.tail")
	if err != nil {
		return err
	}
	if restored {
		mixed, err := s.anyEntries("bog.wal", "bog.commit")
		if err != nil {
			return err
		}
		if mixed {
			return errors.New("mixed ordinary WAL and restore image")
		}
	}
	switch {
	case authorityErr == nil:
		if err := s.recoverSelected(ctx, a, allowCopy); err != nil {
			return err
		}
		if err := s.recoverRetiredGenerations(ctx); err != nil {
			return err
		}
		if err := s.recoverOrdinaryRetirement(restored); err != nil {
			return err
		}
	case restored:
		if err := s.restore(ctx); err != nil {
			return fmt.Errorf("verify and activate restore: %w", err)
		}
	default:
		if err := s.recoverOrdinary(ctx); err != nil {
			return err
		}
		if err := s.reclaim(ctx); err != nil {
			return err
		}
	}
	return s.wal.RecoverTails()
}

// A crash can leave the initial ordinary files behind after the selector
// and its generation are durable. Startup has no live captures of those
// files. The canonical manifest of a restore belongs to the restore point.
func (s *retained) recoverOrdinaryRetirement(restored bool) error {
	names := []string{"bog.wal", "bog.commit"}
	if !restored {
		names = append(names, ordinaryManifest)
	}
	for _, name := range names {
		if err := s.removeRuntimeFile(name); err != nil {
			return fmt.Errorf("retire ordinary artifact %q: %w", name, err)
		}
	}
	if err := s.dir.Sync(); err != nil {
		return err
	}
	s.ordinaryWALRetired = true
	return nil
}

func (s *retained) recoverRetiredGenerations(ctx context.Context) error {
	name, id := s.manifest, [32]byte(s.current.ID)
	var predecessorNames []string
	for {
		b, actual, err := s.readManifest(name)
		if errors.Is(err, os.ErrNotExist) && len(predecessorNames) != 0 {
			predecessorNames = predecessorNames[:len(predecessorNames)-1]
			break
		}
		if err != nil || actual != id {
			return errors.Join(errors.New("invalid retained generation ancestry"), err)
		}
		if name != s.manifest {
			if err := s.catalog.RegisterRetired(ctx, s.dir, history.GenerationID(id)); err != nil {
				return err
			}
		}
		m, _, err := checkpoint.DecodeManifest(b)
		if err != nil {
			return err
		}
		if m.Advance == nil {
			break
		}
		if len(predecessorNames) == maxRetired {
			return errors.New("too many unreclaimed checkpoint predecessors")
		}
		if _, err := hex.Decode(id[:], []byte(m.Advance.Generation)); err != nil {
			return err
		}
		name = checkpoint.GenerationManifestName(id)
		predecessorNames = append(predecessorNames, name)
	}
	if s.startupPin {
		s.startupRetired = predecessorNames
		return nil
	}
	return s.reclaimRecoveredGenerations(ctx, predecessorNames)
}

func (s *retained) reclaimRecoveredGenerations(ctx context.Context, predecessorNames []string) error {
	if err := s.catalog.ReclaimSelected(ctx, s.dir, s.current.ID); err != nil {
		return err
	}
	for i := len(predecessorNames) - 1; i >= 0; i-- {
		if err := s.removeRuntimeFile(predecessorNames[i]); err != nil {
			return err
		}
		if err := s.dir.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (s *retained) anyEntries(names ...string) (bool, error) {
	found := false
	for _, name := range names {
		_, err := s.root.Lstat(name)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		found = found || err == nil
	}
	return found, nil
}

func (s *retained) recoverSelected(ctx context.Context, a wal.Authority, allowCopy bool) error {
	open := s.wal.OpenSelected
	if allowCopy {
		open = s.wal.OpenSelectedCopy
	}
	return open(a, func(c *wal.Capture) error {
		point, err := checkpointPoint(a)
		if err != nil {
			return err
		}
		view := &recoveryView{s: s, name: checkpoint.GenerationManifestName(point.Generation), input: c, point: point}
		switch err := checkpoint.CheckPublication(s.dir); {
		case errors.Is(err, checkpoint.ErrPublicationUncertain):
			if err := s.publisher.RecoverRecoveryView(ctx, func() (checkpoint.RecoveryView, error) { return view, nil }); err != nil {
				return err
			}
		case err != nil:
			return err
		}
		if err := history.RecoverPins(ctx, s.dir); err != nil {
			return fmt.Errorf("recover history pins: %w", err)
		}
		if err := s.installStartup(ctx, point.Generation, false); err != nil {
			return err
		}
		s.ordinal = a.Sequence
		return s.checkBoundary(point.CoveredOffset, point.NextOrdinal)
	})
}

func (s *retained) restore(ctx context.Context) (err error) {
	if err := s.recoverRestorePreparation(); err != nil {
		return err
	}
	var charge *checkpoint.Reservation
	point, input, err := backup.VerifyPinnedRecovery(ctx, s.root, func(start, end int64) error {
		var err error
		charge, err = s.budget.ReserveReplayTail(ctx, start, end)
		return err
	})
	if charge != nil {
		defer charge.Release()
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, input.Close()) }()
	sel := wal.Authority{
		Generation: hex.EncodeToString(point.Generation[:]), CoveredOffset: point.CoveredOffset,
		NextOrdinal: point.NextOrdinal, CommittedEnd: point.CommittedEnd,
		CommittedOrdinal: point.CommittedOrdinal, SuffixSHA256: hex.EncodeToString(point.SuffixSHA256[:]),
	}
	if err := s.activate(ctx, sel, point.Generation, input); err != nil {
		return err
	}
	return s.recoverOrdinaryRetirement(true)
}

// Without a selector, a byte-identical generation copy is evidence of an
// interrupted activation. Remove its unselected output before re-verifying
// the original restore directory, which has an exact file-set contract.
func (s *retained) recoverRestorePreparation() error {
	raw, id, err := s.readManifest(ordinaryManifest)
	if err != nil {
		return err
	}
	if err := s.wal.RecoverStaging(); err != nil {
		return err
	}
	name := checkpoint.GenerationManifestName(id)
	copied, _, err := s.readManifest(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(copied, raw) {
		return errors.New("interrupted activation manifest differs from restore")
	}
	// Retire and sync tails first so a second interruption still has the
	// generation copy to identify the attempt.
	if err := s.wal.RecoverTails(); err != nil {
		return err
	}
	if err := s.removeRuntimeFile(name); err != nil {
		return err
	}
	return s.dir.Sync()
}

func (s *retained) recoverOrdinary(ctx context.Context) (err error) {
	var previous *checkpoint.Manifest
	var id [32]byte
	err = s.wal.OpenOrdinary(func(f *os.File, end int64, ordinal uint64) error {
		err := s.publisher.RecoverCaptured(func() (*checkpoint.Manifest, error) {
			m, err := history.ValidatePinnedAuthority(ctx, s.dir)
			if err != nil {
				return nil, err
			}
			if m.Version != 1 || m.CoveredOffset > end || m.NextOrdinal > ordinal {
				return nil, errors.New("ordinary checkpoint exceeds validated WAL boundary")
			}
			if err := wal.ValidatePrefix(f, m.CoveredOffset, m.NextOrdinal); err != nil {
				return nil, err
			}
			digest, err := rangeDigest(f, 0, m.CoveredOffset)
			if err != nil {
				return nil, err
			}
			if m.SourceSHA256 != hex.EncodeToString(digest[:]) {
				return nil, errors.New("ordinary checkpoint WAL prefix checksum mismatch")
			}
			_, id, err = s.readManifest(ordinaryManifest)
			if err != nil {
				return nil, err
			}
			previous = m
			return m, nil
		})
		if errors.Is(err, checkpoint.ErrPublicationUncertain) && previous != nil {
			sum, err := rangeDigest(f, previous.CoveredOffset, end)
			if err != nil {
				return err
			}
			view := &recoveryView{s: s, name: ordinaryManifest, input: f, point: checkpoint.RecoveryPoint{
				Generation: id, CoveredOffset: previous.CoveredOffset, NextOrdinal: previous.NextOrdinal,
				CommittedEnd: end, CommittedOrdinal: ordinal, SuffixSHA256: sum,
			}}
			return s.publisher.RecoverRecoveryView(ctx, func() (checkpoint.RecoveryView, error) { return view, nil })
		}
		if errors.Is(err, os.ErrNotExist) && previous == nil {
			// Only an absent canonical manifest permits first publication.
			if _, statErr := s.root.Lstat(ordinaryManifest); statErr == nil || !errors.Is(statErr, os.ErrNotExist) {
				return errors.Join(err, statErr)
			}
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	if err := history.RecoverPins(ctx, s.dir); err != nil {
		return fmt.Errorf("recover history pins: %w", err)
	}
	c, err := s.wal.Capture(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Release()) }()
	end, ordinal := c.CommittedEnd(), c.NextOrdinal()
	if s.historical && previous != nil && end-previous.CoveredOffset <= wal.MaxTailBytes && c.FrameCount() <= wal.MaxLiveFrames {
		if err := s.installStartup(ctx, id, true); err != nil {
			return err
		}
		return s.checkBoundary(previous.CoveredOffset, previous.NextOrdinal)
	}
	migrate := checkpointDue(c, 8) || previous != nil && previous.NextOrdinal != 0
	if migrate && previous != nil && end-previous.CoveredOffset <= wal.MaxTailBytes && c.FrameCount() <= wal.MaxLiveFrames {
		var fs syscall.Statfs_t
		if err := syscall.Fstatfs(int(s.dir.Fd()), &fs); err != nil {
			return fmt.Errorf("stat filesystem for ordinary checkpoint migration: %w", err)
		}
		if fs.Bavail == 0 {
			// Validated history and a bounded committed suffix can serve
			// immediately. Maintenance can advance once space returns.
			if err := s.installStartup(ctx, id, true); err != nil {
				return err
			}
			return s.checkBoundary(previous.CoveredOffset, previous.NextOrdinal)
		}
	}
	target, next := int64(8), uint64(0)
	if migrate {
		target, next = end, ordinal
	}
	if previous == nil || previous.CoveredOffset != target {
		sum, err := rangeDigest(c, 0, target)
		if err != nil {
			return err
		}
		if _, err := s.publisher.PublishCaptured(ctx, c, target, previous, next, hex.EncodeToString(sum[:])); err != nil {
			return err
		}
		_, id, err = s.readManifest(ordinaryManifest)
		if err != nil {
			return err
		}
	}
	if migrate {
		sel := wal.Authority{
			Generation: hex.EncodeToString(id[:]), CoveredOffset: end,
			NextOrdinal: ordinal, CommittedEnd: end, CommittedOrdinal: ordinal,
		}
		return s.activate(ctx, sel, id, c)
	}
	if err := s.installStartup(ctx, id, true); err != nil {
		return err
	}
	return s.checkBoundary(target, next)
}

func (s *retained) activate(ctx context.Context, a wal.Authority, id [32]byte, input io.ReaderAt) (err error) {
	raw, actual, err := s.readManifest(ordinaryManifest)
	if err != nil {
		return err
	}
	if actual != id {
		return errors.New("activation manifest changed after verification")
	}
	m, _, err := checkpoint.DecodeManifest(raw)
	if err != nil {
		return err
	}
	if m.CoveredOffset != a.CoveredOffset || m.NextOrdinal != a.NextOrdinal {
		return errors.New("activation manifest and WAL boundaries differ")
	}
	if err := s.wal.EnsureArtifact(checkpoint.GenerationManifestName(id), raw); err != nil {
		return err
	}
	ticket, err := s.catalog.ReserveReplacement(ctx)
	if err != nil {
		return err
	}
	defer ticket.Close()
	if a.NextOrdinal != 0 {
		a.Sequence = 1
	}
	tail, err := s.wal.Activate(ctx, a, input)
	s.ordinal = a.Sequence
	if tail.Drained != nil {
		s.retired = append(s.retired, retiredGeneration{manifest: ordinaryManifest, tail: tail, ordinary: true})
	}
	if err != nil {
		return err
	}
	return s.installSelected(ctx, ticket, id)
}

func (s *retained) checkBoundary(at int64, ordinal uint64) error {
	if s.current.Boundary.CoveredOffset != at || s.current.Boundary.NextOrdinal != ordinal {
		return errors.New("selected checkpoint and WAL boundaries differ")
	}
	return nil
}

func (s *retained) installStartup(ctx context.Context, id history.GenerationID, ordinary bool) error {
	g, lockPinned, err := s.catalog.InstallStartup(ctx, s.dir, id, ordinary)
	if err != nil {
		return err
	}
	name := checkpoint.GenerationManifestName(id)
	if ordinary {
		name = ordinaryManifest
	}
	s.current, s.manifest, s.startupPin = g, name, lockPinned
	return nil
}

func (s *retained) installSelected(ctx context.Context, ticket *history.Replacement, id history.GenerationID) error {
	g, err := ticket.ReplaceSelected(ctx, s.dir, id)
	if g.Drained != nil {
		s.current, s.manifest = g, checkpoint.GenerationManifestName(id)
	}
	return err
}

func (s *retained) readManifest(name string) (_ []byte, _ [32]byte, err error) {
	f, err := s.wal.ReadArtifact(name)
	if err != nil {
		return nil, [32]byte{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	b, err := io.ReadAll(io.LimitReader(f, manifestLimit+1))
	if err != nil {
		return nil, [32]byte{}, err
	}
	_, id, err := checkpoint.DecodeManifest(b)
	return b, id, err
}

func rangeDigest(input io.ReaderAt, start, end int64) ([32]byte, error) {
	h := sha256.New()
	n, err := io.Copy(h, io.NewSectionReader(input, start, end-start))
	if err == nil && n != end-start {
		err = io.ErrUnexpectedEOF
	}
	return [32]byte(h.Sum(nil)), err
}

func checkpointPoint(a wal.Authority) (point checkpoint.RecoveryPoint, err error) {
	point.CoveredOffset, point.NextOrdinal = a.CoveredOffset, a.NextOrdinal
	point.CommittedEnd, point.CommittedOrdinal = a.CommittedEnd, a.CommittedOrdinal
	_, genErr := hex.Decode(point.Generation[:], []byte(a.Generation))
	_, sumErr := hex.Decode(point.SuffixSHA256[:], []byte(a.SuffixSHA256))
	return point, errors.Join(genErr, sumErr)
}

type recoveryView struct {
	s     *retained
	input io.ReaderAt
	point checkpoint.RecoveryPoint
	name  string

	segmentsOnce sync.Once
	segments     map[string]bool
	segmentsErr  error
}

func (v *recoveryView) Point() checkpoint.RecoveryPoint { return v.point }
func (v *recoveryView) OpenManifest() (io.ReadCloser, error) {
	f, err := v.s.wal.ReadArtifact(v.name)
	if err != nil {
		return nil, err
	}
	return f, nil
}
func (v *recoveryView) OpenSegment(name string) (io.ReadCloser, error) {
	v.segmentsOnce.Do(func() {
		raw, id, err := v.s.readManifest(v.name)
		if err != nil || id != v.point.Generation {
			v.segmentsErr = errors.Join(errors.New("captured manifest changed"), err)
			return
		}
		m, _, err := checkpoint.DecodeManifest(raw)
		if err != nil {
			v.segmentsErr = err
			return
		}
		v.segments = make(map[string]bool, len(m.Segments))
		for _, segment := range m.Segments {
			v.segments[segment.Name] = true
		}
	})
	if v.segmentsErr != nil {
		return nil, v.segmentsErr
	}
	if !v.segments[name] {
		return nil, fmt.Errorf("segment %q is outside the captured manifest", name)
	}
	f, err := v.s.wal.ReadArtifact(name)
	if err != nil {
		return nil, err
	}
	return f, nil
}
func (v *recoveryView) OpenSuffix() (io.ReadCloser, error) {
	p := v.point
	return io.NopCloser(io.NewSectionReader(v.input, p.CoveredOffset, p.CommittedEnd-p.CoveredOffset)), nil
}
