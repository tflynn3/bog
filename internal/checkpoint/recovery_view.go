package checkpoint

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/trace"
	"syscall"

	"bog/internal/store"
)

const generationPrefix = "bog-checkpoint-"

// GenerationManifestName is the immutable data-directory name for a
// retained manifest. Backup images retain the canonical bog.checkpoint name.
func GenerationManifestName(id [32]byte) string {
	return generationPrefix + hex.EncodeToString(id[:])
}

func validGenerationName(name string) bool {
	return len(name) == len(generationPrefix)+64 && name[:len(generationPrefix)] == generationPrefix &&
		lowercaseDigest(name[len(generationPrefix):])
}

func (a *publicationAttempt) stageGeneration(id [32]byte, b []byte) error {
	name := GenerationManifestName(id)
	path := stageDir + "/" + name
	if err := a.writeNew(path, b); err != nil {
		return err
	}
	info, err := a.pub.root.Lstat(path)
	if err != nil {
		return err
	}
	a.manifest = &ownedSegment{Name: name, Inode: info.Sys().(*syscall.Stat_t).Ino, Size: int64(len(b)), SHA256: digest(b)}
	return nil
}

// PreparedGeneration is the manifest of a live publication attempt. It is
// valid during the selection callback, while the publisher holds its lock.
type PreparedGeneration struct {
	id       [32]byte
	manifest *Manifest
	size     int64
	digest   string
}

func (g PreparedGeneration) ID() [32]byte { return g.id }

// VerifyInstalled checks that the owned file still contains the exact bytes
// the publisher encoded and staged. The returned manifest is borrowed and
// read-only. The caller still validates its referenced blocks and pins the
// generation before selecting it.
func (g PreparedGeneration) VerifyInstalled(ctx context.Context, dir *os.File) (_ Manifest, err error) {
	if g.manifest == nil || dir == nil {
		return Manifest{}, os.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return Manifest{}, err
	}
	name := GenerationManifestName(g.id)
	if g.manifest.Version != 3 {
		// The legacy encoder does not validate the manifest before writing it.
		b, err := readPublicationFile(dir, name, g.size)
		if err != nil {
			return Manifest{}, err
		}
		if int64(len(b)) != g.size || digest(b) != g.digest {
			return Manifest{}, fmt.Errorf("%w: installed manifest changed", ErrIntegrity)
		}
		m, id, err := DecodeManifest(b)
		if err != nil {
			return Manifest{}, err
		}
		if id != g.id {
			return Manifest{}, fmt.Errorf("%w: installed manifest identity changed", ErrIntegrity)
		}
		return *m, ctx.Err()
	}
	f, err := openPublicationFile(dir, name)
	if err != nil {
		return Manifest{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	h := sha256.New()
	r := io.LimitReader(recoveryReader{ctx, f}, g.size+1)
	n, err := io.CopyBuffer(h, r, make([]byte, min(g.size+1, 32<<10)))
	if err != nil {
		return Manifest{}, err
	}
	var sum [sha256.Size]byte
	if n != g.size || hex.EncodeToString(h.Sum(sum[:0])) != g.digest {
		return Manifest{}, fmt.Errorf("%w: installed manifest changed", ErrIntegrity)
	}
	if err := ctx.Err(); err != nil {
		return Manifest{}, err
	}
	return *g.manifest, nil
}

func (p *publication) validateInstalledGeneration(ctx context.Context, id [32]byte) error {
	name := GenerationManifestName(id)
	b, err := readPublicationFile(p.dir, name, MaxManifestBytes)
	if err != nil {
		return err
	}
	installed, actual, err := DecodeManifest(b)
	if err != nil {
		return err
	}
	if actual != id {
		return fmt.Errorf("%w: installed manifest changed", ErrIntegrity)
	}
	return validateManifestBlocks(ctx, *installed, func(name string) (io.ReadCloser, error) {
		return openPublicationFile(p.dir, name)
	}, nil)
}

func readViewManifest(ctx context.Context, view RecoveryView, point RecoveryPoint) (_ *Manifest, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, err := view.OpenManifest()
	if err != nil {
		return nil, fmt.Errorf("open captured checkpoint manifest: %w", err)
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	b, err := io.ReadAll(io.LimitReader(recoveryReader{ctx, r}, MaxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	m, id, err := DecodeManifest(b)
	if err != nil {
		return nil, err
	}
	if id != point.Generation || m.CoveredOffset != point.CoveredOffset || m.NextOrdinal != point.NextOrdinal {
		return nil, fmt.Errorf("%w: captured manifest does not match recovery point", ErrIntegrity)
	}
	return m, nil
}

func (p *publication) validateViewGeneration(ctx context.Context, view RecoveryView, point RecoveryPoint) (*Manifest, error) {
	m, err := readViewManifest(ctx, view, point)
	if err != nil {
		return nil, err
	}
	if err := validateManifestBlocks(ctx, *m, view.OpenSegment, nil); err != nil {
		return nil, err
	}
	return m, p.verifyViewSegments(ctx, m)
}

func (p *publication) verifyViewSegments(ctx context.Context, m *Manifest) error {
	// Ensure the immutable files referenced by the successor are present in
	// the owned directory, even when the view opens them through another pin.
	var scratch [32 << 10]byte
	var bytes int64
	for _, s := range m.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.verifyPreviousSegment(ctx, s, &scratch); err != nil {
			return err
		}
		bytes += s.Size
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "checkpoint.predecessor-reread", "bytes=%d segments=%d", bytes, len(m.Segments))
	}
	return nil
}

func checkViewPoint(point RecoveryPoint, maxBytes uint64) error {
	if point.CoveredOffset < 8 || point.CommittedEnd < point.CoveredOffset ||
		point.CommittedOrdinal < point.NextOrdinal ||
		(point.CommittedEnd == point.CoveredOffset) != (point.CommittedOrdinal == point.NextOrdinal) {
		return fmt.Errorf("%w: inconsistent captured suffix bounds", ErrIntegrity)
	}
	if size := uint64(point.CommittedEnd - point.CoveredOffset); size > maxBytes {
		return &ExhaustedError{Resource: ReplayTailBytes, Limit: maxBytes, Need: size}
	}
	return nil
}

// scanView validates the entire captured suffix in one pass. The prefix passed
// to visit ends at cutoff. Splitting the decoder there enforces a whole frame
// boundary and lets the owner bind the remainder when selecting the successor.
func scanView(ctx context.Context, view RecoveryView, point RecoveryPoint, cutoff int64, ordinal uint64,
	visit func(uint64, []store.Row) error) (consumed, remaining [32]byte, err error) {
	if err := ctx.Err(); err != nil {
		return consumed, remaining, err
	}
	r, err := view.OpenSuffix()
	if err != nil {
		return consumed, remaining, fmt.Errorf("open captured suffix: %w", err)
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	in := recoveryReader{ctx, r}
	whole := sha256.New()
	source := io.TeeReader(in, whole)
	next := point.NextOrdinal
	replay := func(start, end int64, visit func(uint64, []store.Row) error) error {
		return scanFrames(ctx, source, start, end, next, func(_, _ int64, first uint64, rows []store.Row) error {
			next = first + uint64(len(rows))
			if visit != nil {
				return visit(first, rows)
			}
			return nil
		})
	}
	if err := replay(point.CoveredOffset, cutoff, visit); err != nil {
		return consumed, remaining, err
	}
	if next != ordinal {
		return consumed, remaining, fmt.Errorf("%w: checkpoint cutoff ordinal mismatch", ErrIntegrity)
	}
	consumed = [32]byte(whole.Sum(nil))
	part := sha256.New()
	source = io.TeeReader(in, io.MultiWriter(whole, part))
	if err := replay(cutoff, point.CommittedEnd, nil); err != nil {
		return consumed, remaining, err
	}
	if err := requireEnd(in); err != nil {
		return consumed, remaining, err
	}
	if next != point.CommittedOrdinal || [32]byte(whole.Sum(nil)) != point.SuffixSHA256 {
		return consumed, remaining, fmt.Errorf("%w: captured suffix ordinal or digest mismatch", ErrIntegrity)
	}
	return consumed, [32]byte(part.Sum(nil)), ctx.Err()
}

// Decode ahead of the packed block writer for large advances. Keep at most
// one queued whole frame, preserve append order and join the reader before
// settling publication or releasing the view.
type scanCheckpointPrefix func(context.Context, func(uint64, []store.Row) error) ([32]byte, error)

func scanPreparedPrefix(ctx context.Context, scan scanCheckpointPrefix,
	visit func(uint64, []store.Row) error,
) ([32]byte, error) {
	type batch struct {
		first uint64
		rows  []store.Row
	}
	type result struct {
		consumed [32]byte
		err      error
	}
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	batches := make(chan batch, 1)
	done := make(chan result, 1)
	go func() {
		consumed, err := scan(scanCtx, func(first uint64, rows []store.Row) error {
			select {
			case batches <- batch{first, rows}:
				return nil
			case <-scanCtx.Done():
				return scanCtx.Err()
			}
		})
		close(batches)
		done <- result{consumed, err}
	}()
	var err error
	for b := range batches {
		if err = visit(b.first, b.rows); err != nil {
			cancel()
			break
		}
	}
	r := <-done
	return r.consumed, errors.Join(err, r.err)
}

// ErrSelectionUnchanged marks a selector refusal that left the predecessor
// authoritative. The publisher can remove the unselected successor.
var ErrSelectionUnchanged = errors.New("checkpoint selector left authority unchanged")

// PublishRecoveryView advances to a strict whole-frame cutoff and stages a
// retained generation. The caller holds the WAL directory lock and view pin. The
// selector runs with the publication lock held after the files are durable.
// It checks that the predecessor remains selected, reconciles any later
// commits, and durably selects a manifest and tail together. The point it
// receives describes the remainder of the captured suffix at the new boundary.
// Selector errors are uncertain unless they wrap ErrSelectionUnchanged.
// RecoverRecoveryView resolves uncertain selection or interrupted cleanup.
// A returned manifest means selection succeeded, even if cleanup failed.
func (p *Publisher) PublishRecoveryView(ctx context.Context, view RecoveryView, cutoff int64, ordinal uint64,
	selectSuccessor func(context.Context, RecoveryPoint) error) (*Manifest, error) {
	if selectSuccessor == nil {
		return nil, errors.New("checkpoint publication requires a selector")
	}
	return p.publishRecoveryView(ctx, view, cutoff, ordinal, func(ctx context.Context, point RecoveryPoint, _ PreparedGeneration) error {
		return selectSuccessor(ctx, point)
	}, nil)
}

// LiveRecoveryView binds checkpoint input to the WAL owner's per-frame
// commit metadata. ScanCheckpointPrefix verifies the exact frame extent from
// Point's covered boundary and returns its byte digest after the scan.
type LiveRecoveryView interface {
	RecoveryView
	ScanCheckpointPrefix(context.Context, int64, uint64, func(uint64, []store.Row) error) ([32]byte, error)
}

// livePredecessorVerifier is implemented by a view paired with a validated
// history pin. It must check every referenced file in the publication
// directory against the identities recorded when that generation was read.
type livePredecessorVerifier interface {
	VerifyCheckpointPredecessor(context.Context, *os.File, [32]byte, *Manifest) error
}

// PublishPreparedRecoveryView stages a generation from the verified prefix.
// The caller keeps its paired pins and must verify the remaining frames of
// the same capture, validate and pin the installed generation, and durably
// select both together. The callback receives the prepared manifest.
func (p *Publisher) PublishPreparedRecoveryView(ctx context.Context, view LiveRecoveryView, cutoff int64, ordinal uint64,
	selectSuccessor func(context.Context, PreparedGeneration) error) (*Manifest, error) {
	if view == nil || selectSuccessor == nil {
		return nil, errors.New("prepared checkpoint publication requires a view and selector")
	}
	return p.publishRecoveryView(ctx, view, cutoff, ordinal, func(ctx context.Context, _ RecoveryPoint, g PreparedGeneration) error {
		return selectSuccessor(ctx, g)
	}, func(ctx context.Context, visit func(uint64, []store.Row) error) ([32]byte, error) {
		return view.ScanCheckpointPrefix(ctx, cutoff, ordinal, visit)
	})
}

func (p *Publisher) publishRecoveryView(ctx context.Context, view RecoveryView, cutoff int64, ordinal uint64,
	selectSuccessor func(context.Context, RecoveryPoint, PreparedGeneration) error, scanPrefix scanCheckpointPrefix) (_ *Manifest, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if view == nil || selectSuccessor == nil || p.stage.budget == nil {
		return nil, errors.New("checkpoint publication requires a view, selector and budget")
	}
	if !p.mu.TryLock() {
		return nil, syscall.EWOULDBLOCK
	}
	defer p.mu.Unlock()
	if p.stage.pending {
		return nil, ErrPublicationUncertain
	}
	point := view.Point()
	if err := checkViewPoint(point, p.stage.budget.limit[ReplayTailBytes]); err != nil {
		return nil, err
	}
	if cutoff <= point.CoveredOffset || cutoff > point.CommittedEnd ||
		ordinal <= point.NextOrdinal || ordinal > point.CommittedOrdinal {
		return nil, fmt.Errorf("%w: invalid checkpoint cutoff", ErrIntegrity)
	}
	pub, lock, err := lockOwnedPublication(p.root, p.dir)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	if err := CheckPublication(p.dir); err != nil {
		return nil, err
	}
	var old *Manifest
	verification := trace.StartRegion(ctx, "checkpoint.verify-predecessor")
	prepared := scanPrefix != nil
	if prepared {
		old, err = readViewManifest(ctx, view, point)
		if err == nil {
			if pinned, ok := view.(livePredecessorVerifier); ok {
				err = pinned.VerifyCheckpointPredecessor(ctx, pub.dir, point.Generation, old)
			} else {
				err = pub.verifyViewSegments(ctx, old)
			}
		}
	} else {
		old, err = pub.validateViewGeneration(ctx, view, point)
	}
	verification.End()
	if err != nil {
		return nil, err
	}
	m := &Manifest{Version: 2, CoveredOffset: cutoff, NextOrdinal: old.NextOrdinal, Segments: old.Segments,
		Advance: &Advance{Generation: hex.EncodeToString(point.Generation[:]), CoveredOffset: point.CoveredOffset, NextOrdinal: point.NextOrdinal}}
	if p.archives || old.Version == 3 {
		m.Version = 3
		if old.Version == 3 {
			m.LegacySegments, m.LegacyRows = old.LegacySegments, old.LegacyRows
		} else {
			m.LegacySegments, m.LegacyRows = len(old.Segments), old.NextOrdinal
		}
	}
	successor := RecoveryPoint{CoveredOffset: cutoff, NextOrdinal: ordinal, CommittedEnd: point.CommittedEnd,
		CommittedOrdinal: point.CommittedOrdinal}
	pub.stage = &p.stage
	pub.selectionValidatesBlocks = prepared
	pub.dictionary, pub.packed, pub.archivePacking = p.dictionary, p.packed, p.archivePacking
	parallelBuild := prepared && pub.packed && cutoff-point.CoveredOffset >= 32<<20 && runtime.GOMAXPROCS(0) >= 4
	pub.pipelineArchivePacking = parallelBuild && pub.archivePacking
	return pub.publishGeneration(ctx, m, &ordinal, func(visit func(uint64, []store.Row) error) error {
		var consumed, remaining [32]byte
		var err error
		switch {
		case !prepared:
			consumed, remaining, err = scanView(ctx, view, point, cutoff, ordinal, visit)
		case parallelBuild:
			consumed, err = scanPreparedPrefix(ctx, scanPrefix, visit)
		default:
			consumed, err = scanPrefix(ctx, visit)
		}
		m.Advance.ConsumedSHA256 = hex.EncodeToString(consumed[:])
		successor.SuffixSHA256 = remaining
		return err
	}, func(g PreparedGeneration) error {
		successor.Generation = g.ID()
		return selectSuccessor(ctx, successor, g)
	})
}

// RecoverRecoveryView validates the selected view before settling a pending
// publication. The loader runs under the publication lock and must validate
// and sync the owner's authority record and tail identity. The caller holds
// the WAL directory lock and keeps the returned view pinned through recovery.
func (p *Publisher) RecoverRecoveryView(ctx context.Context, selected func() (RecoveryView, error)) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if selected == nil || p.stage.budget == nil {
		return errors.New("checkpoint recovery requires an authority loader and budget")
	}
	if !p.mu.TryLock() {
		return syscall.EWOULDBLOCK
	}
	defer p.mu.Unlock()
	pub, lock, err := lockOwnedPublication(p.root, p.dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	pub.cleanupContext = ctx
	info, err := p.root.Lstat(stageDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if info != nil {
		if err := checkStaging(info); err != nil {
			return err
		}
	}
	view, err := selected()
	if err != nil {
		return err
	}
	if view == nil {
		return fmt.Errorf("%w: missing selected recovery view", ErrIntegrity)
	}
	point := view.Point()
	if err := checkViewPoint(point, p.stage.budget.limit[ReplayTailBytes]); err != nil {
		return err
	}
	m, err := pub.validateViewGeneration(ctx, view, point)
	if err != nil {
		return err
	}
	// A restored v2 image can supply the canonical manifest through the
	// loader. An installed candidate is reachable only by payload identity.
	if _, _, err := scanView(ctx, view, point, point.CoveredOffset, point.NextOrdinal, nil); err != nil {
		return err
	}
	if err := p.dir.Sync(); err != nil {
		return err
	}
	if info != nil {
		if err := pub.recoverStaging(info, m, GenerationManifestName(point.Generation)); err != nil {
			return errors.Join(ErrPublicationUncertain, err)
		}
	}
	p.stage.settle()
	return nil
}
