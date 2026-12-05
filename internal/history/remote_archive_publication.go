package history

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

// ConfigureArchive loads durable placement before checkpoint recovery. Call
// once under the data-directory owner, before acquiring any catalog readers.
func (c *Catalog) ConfigureArchive(dir *os.File, archive ArchiveStore) error {
	p, err := readArchivePlacement(dir, archive)
	if err != nil {
		return err
	}
	if archive == nil {
		return nil
	}
	if err := pruneRemoteSearchIndexes(dir, p); err != nil {
		return err
	}
	f, _, err := openRegular(dir, archivePlacementStage)
	switch {
	case err == nil:
		if err := errors.Join(f.Close(), unlinkat(int(dir.Fd()), archivePlacementStage)); err != nil {
			return err
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	if err := dir.Sync(); err != nil {
		return err
	}
	c.archive = p
	return nil
}

// ValidatePlacedCheckpoint is used during interrupted checkpoint publication.
// Placements are already durable and require only local metadata validation.
func (c *Catalog) ValidatePlacedCheckpoint(ctx context.Context, dir *os.File, m checkpoint.Manifest, id GenerationID) error {
	c.replace.Lock()
	defer c.replace.Unlock()
	g, err := validateGeneration(ctx, dir, m, id, validationOptions{archive: c.archive})
	if err != nil {
		return err
	}
	defer g.releaseRequestIndexes()
	if c.archive != nil && g.remoteRows != c.archive.rows {
		return corrupt(archivePlacementName, "placement references runs outside the selected checkpoint")
	}
	return nil
}

func (c *Catalog) HasArchiveRetirements() bool {
	c.replace.Lock()
	defer c.replace.Unlock()
	return c.archive != nil && len(c.retired) != 0
}

// ArchiveReceipt counts newly published rows and all durable archived rows
// after this operation. An unchanged retry has zero NewRows.
type ArchiveReceipt struct {
	NewRows      uint64 `json:"new_rows"`
	ArchivedRows uint64 `json:"archived_rows"`
}

// ArchiveOffload holds verified remote placements prepared from a pinned
// catalog view. Publication rechecks their identity against the current view.
type ArchiveOffload struct {
	catalog *Catalog
	runs    map[string]*archiveRun
}

// PrepareOffload transfers and verifies a sealed selection without holding
// capture, owner or publication locks across object requests.
func (c *Catalog) PrepareOffload(ctx context.Context, before time.Time) (_ *ArchiveOffload, err error) {
	r, err := c.AcquireCurrentUntil(ctx, time.Time{})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()

	c.replace.Lock()
	archive := c.archive
	builder := remoteSearchBuilder{projector: c.projector, events: c.events}
	c.replace.Unlock()
	defer func() {
		if builder.encoder != nil {
			err = errors.Join(err, builder.encoder.Close())
		}
	}()
	if archive == nil {
		return nil, os.ErrInvalid
	}
	runs := make(map[string]*archiveRun)
	var block, part []byte
	for i := range r.gen.segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s := &r.gen.segments[i]
		if s.remote != nil || s.archiveRows == 0 || !s.hi.Before(before) {
			continue
		}
		size := int(s.encodedSize())
		if cap(block) < size {
			block = make([]byte, size)
		}
		// readVerified updates the stat on its receiver. Keep the capture
		// immutable while revalidating the bytes for upload.
		local := *s
		if err := local.readVerified(r.gen.dir, block[:size]); err != nil {
			return nil, err
		}
		run := makeArchiveRun(archive.store, s, block[:size])
		putErr := archive.store.Put(ctx, run.digest, block[:size])
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if part == nil {
			part = make([]byte, ArchiveRangeSize)
		}
		h := sha256.New()
		for at := int64(0); at < run.size; at += ArchiveRangeSize {
			b := part[:min(int64(ArchiveRangeSize), run.size-at)]
			if err := run.fetch(ctx, b, at); err != nil {
				return nil, errors.Join(err, putErr)
			}
			if _, err := h.Write(b); err != nil {
				return nil, err
			}
		}
		if [sha256.Size]byte(h.Sum(nil)) != run.digest {
			return nil, fmt.Errorf("%w: object %x digest mismatch", store.ErrArchiveUnavailable, run.digest)
		}
		data, err := builder.build(ctx, block[:size], run.digest)
		if err != nil {
			return nil, err
		}
		encoded, err := builder.pack(data)
		if err != nil {
			return nil, err
		}
		run.search = archiveDiskSearch{Bytes: uint32(len(encoded)), PlainBytes: uint32(len(data)), Digest: sha256.Sum256(encoded)}
		c.replace.Lock()
		err = run.search.publish(ctx, r.gen.dir, s.name, r.gen.stagingBudget, encoded)
		c.replace.Unlock()
		if err != nil {
			return nil, err
		}
		runs[s.name] = run
	}
	return &ArchiveOffload{catalog: c, runs: runs}, nil
}

// Publish installs the verified placement using local I/O only. The owner
// serializes this step with checkpoint maintenance. A populated Generation
// means installation succeeded even if a subsequent cleanup returned an error.
func (offload *ArchiveOffload) Publish(ctx context.Context) (_ ArchiveReceipt, _ Generation, err error) {
	c, runs := offload.catalog, offload.runs
	c.replace.Lock()
	defer c.replace.Unlock()
	if err := ctx.Err(); err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}
	prev := c.current
	if prev == nil {
		return ArchiveReceipt{}, Generation{}, os.ErrClosed
	}
	if len(runs) == 0 {
		return ArchiveReceipt{ArchivedRows: c.archive.rows}, Generation{}, nil
	}
	if prev.publicationLock != nil {
		return ArchiveReceipt{}, Generation{}, checkpoint.ErrExhausted
	}
	ticket, err := c.ReserveReplacement(ctx)
	if err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}
	defer ticket.Close()
	dir, info, err := openPinnedDirectory(prev.dir)
	if err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}
	active := false
	defer func() {
		if !active {
			err = errors.Join(err, dir.Close())
		}
	}()
	lock, err := checkpoint.LockPublication(dir, true)
	if err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}
	defer func() {
		err = errors.Join(err, lock.Close())
		if active {
			// The retiring generation can remove its pin under a shared
			// publication lock once the placement lock has been released.
			err = errors.Join(err, prev.release())
		}
	}()
	if err := checkpoint.CheckPublication(dir); err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}

	next := &generation{
		info: prev.info, dir: dir, dirInfo: info, drained: make(chan struct{}),
		segments: make([]segment, len(prev.segments)), projector: prev.projector, stagingBudget: prev.stagingBudget,
		remoteRows: prev.remoteRows,
	}
	next.info.Drained = next.drained
	defer func() {
		if !active {
			next.releaseRequestIndexes()
		}
	}()
	p := &archivePlacement{store: c.archive.store, runs: maps.Clone(c.archive.runs), rows: c.archive.rows}
	var added uint64
	matched := 0
	for i := range prev.segments {
		old := &prev.segments[i]
		s := &next.segments[i]
		run := runs[old.name]
		if run != nil {
			matched++
		}
		if run != nil && old.remote == nil {
			if old.digest != run.digest || old.encodedSize() != run.size || old.archiveRows != run.rows || !old.dense {
				return ArchiveReceipt{}, Generation{}, corrupt(old.name, "archive candidate changed")
			}
			if err := old.checkIdentity(dir); err != nil {
				return ArchiveReceipt{}, Generation{}, err
			}
			if old.events.count != 0 {
				next.info.EventSegments--
			}
			*s = segment{name: old.name, digest: old.digest, archiveRows: old.archiveRows, archiveFirst: old.archiveFirst, cold: old.cold}
			meta := checkpoint.Segment{Name: s.name, Size: run.size, ArchiveRows: run.rows}
			if old.block.Info.DictionaryRows != 0 {
				meta.DecodedSize = int64(old.block.Info.DecodedSize)
			}
			if err := run.install(s, meta); err != nil {
				return ArchiveReceipt{}, Generation{}, err
			}
			p.runs[s.name] = run
			added += uint64(run.rows)
			continue
		}
		*s = *old
		s.requests = shareSegmentRequests(old.requests)
		if s.events.dir == prev.dir {
			s.events.dir = dir
		}
		if s.events.projection.dir == prev.dir {
			s.events.projection.dir = dir
		}
	}
	if matched != len(runs) {
		return ArchiveReceipt{}, Generation{}, errors.New("archive selection changed during upload")
	}
	if added == 0 {
		return ArchiveReceipt{ArchivedRows: p.rows}, Generation{}, nil
	}
	if len(p.runs) > checkpoint.MaxArchiveSegments {
		return ArchiveReceipt{}, Generation{}, checkpoint.ErrExhausted
	}
	p.rows += added
	next.remoteRows += added
	if _, err := next.registerPin(ctx); err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}
	defer func() {
		if !active {
			err = errors.Join(err, unlinkPin(dir, next.pin.Name()), next.pin.Close())
		}
	}()
	if err := ctx.Err(); err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}
	if err := writeArchivePlacement(dir, p); err != nil {
		return ArchiveReceipt{}, Generation{}, err
	}

	// The placement is now durable. Install even if the HTTP client has
	// disconnected so retries see one publication and report zero new rows.
	next.refs.Store(1)
	next.charge, ticket.charge = ticket.charge, nil
	c.trackSuperseded(prev, next)
	c.mu.Lock()
	c.current = next
	c.archive = p
	c.mu.Unlock()
	active = true
	return ArchiveReceipt{NewRows: added, ArchivedRows: p.rows}, next.info, nil
}

// registerArchiveCopies records leftover local copies after recovery. It
// runs under the publication lock and verifies the inode and bytes before
// registering each candidate for pin-aware deletion.
func (c *Catalog) registerArchiveCopies(ctx context.Context, g *generation) (err error) {
	if g.remoteRows == 0 {
		return nil
	}
	var buf []byte
	var candidates map[string]os.FileInfo
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		s := &g.segments[i]
		if s.remote == nil {
			continue
		}
		f, stat, err := openRegular(g.dir, s.name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		size := int(s.remote.size)
		if cap(buf) < size {
			buf = make([]byte, size)
		}
		local := *s
		local.stat = stat
		if err := local.readVerified(g.dir, buf[:size]); err != nil {
			return err
		}
		if candidates == nil {
			candidates = make(map[string]os.FileInfo)
		}
		candidates[s.name] = local.stat
	}
	if len(candidates) != 0 {
		c.retired = append(c.retired, retiredDirectory{info: g.dirInfo, segments: candidates})
	}
	return nil
}
