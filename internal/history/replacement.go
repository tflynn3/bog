package history

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/trace"
	"sync"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

type directoryOpener func() (*os.File, os.FileInfo, error)

// Replacement owns a reserved generation slot until Close or successful
// installation. A failed installation leaves the reservation available for retry.
type Replacement struct {
	mu      sync.Mutex
	catalog *Catalog
	charge  *checkpoint.Reservation
}

// ReserveReplacement admits a successor before its manifest is published.
// The owner serializes publication and catalog activation under its own lock.
func (c *Catalog) ReserveReplacement(ctx context.Context) (*Replacement, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ticket := &Replacement{catalog: c}
	if c.budget != nil {
		var err error
		ticket.charge, err = c.budget.Reserve(ctx, checkpoint.PinnedGenerations, 1)
		if err != nil {
			return nil, err
		}
	}
	return ticket, nil
}

// Close releases an unused slot. It is safe to call more than once.
func (r *Replacement) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.charge != nil {
		r.charge.Release()
	}
	r.catalog, r.charge = nil, nil
}

// ReplacePinned validates the durable successor, pins it and installs it for
// new captures. A populated Generation means installation succeeded even if
// releasing the previous generation or closing the lock reports an error.
func (r *Replacement) ReplacePinned(ctx context.Context, dir *os.File) (Generation, error) {
	return r.replace(ctx, manifestName, func() (*os.File, os.FileInfo, error) { return openPinnedDirectory(dir) })
}

// ReplaceSelected installs the generation named by the durable runtime selector.
func (r *Replacement) ReplaceSelected(ctx context.Context, dir *os.File, id GenerationID) (Generation, error) {
	g, _, err := r.install(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	}, &id, false, false, nil)
	return g, err
}

func (r *Replacement) replace(ctx context.Context, name string, open directoryOpener) (Generation, error) {
	g, _, err := r.install(ctx, name, open, nil, false, false, nil)
	return g, err
}

// InstallStartup installs the generation selected and validated by the caller
// during WAL recovery. On a clean pin allocation failure due to ENOSPC, it
// transfers the exclusive publication lock to the generation and returns
// lockPinned=true. The caller must defer publication and reclamation until
// PromoteStartupPin completes. Closing the catalog retires the generation,
// and the last reference releases either kind of pin.
func (c *Catalog) InstallStartup(ctx context.Context, dir *os.File, id GenerationID, ordinary bool) (Generation, bool, error) {
	r, err := c.ReserveReplacement(ctx)
	if err != nil {
		return Generation{}, false, err
	}
	defer r.Close()
	name := checkpoint.GenerationManifestName(id)
	if ordinary {
		name = manifestName
	}
	return r.install(ctx, name, func() (*os.File, os.FileInfo, error) { return openPinnedDirectory(dir) }, &id, true, false, nil)
}

// WithPreparedSelected verifies the successor under the caller's checkpoint
// publication lock. The caller pins it before selecting the WAL authority,
// then installs it once selection is durable, while excluding paired captures.
// A refusal releases any unused pin.
func (r *Replacement) WithPreparedSelected(ctx context.Context, dir *os.File, id GenerationID,
	selectAndInstall func(pin func() error, install func() Generation) error,
) error {
	_, _, err := r.install(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	}, &id, false, false, selectAndInstall)
	return err
}

// WithPreparedSuccessor validates an installed candidate under the checkpoint
// publication lock. An append-only candidate can reuse pinned, verified
// predecessor indexes. The callback must pin before selecting the successor.
func (r *Replacement) WithPreparedSuccessor(ctx context.Context, dir *os.File, id GenerationID,
	selectAndInstall func(pin func() error, install func() Generation) error,
) error {
	if selectAndInstall == nil {
		return os.ErrInvalid
	}
	_, _, err := r.install(ctx, checkpoint.GenerationManifestName(id), func() (*os.File, os.FileInfo, error) {
		return openPinnedDirectory(dir)
	}, &id, false, true, selectAndInstall)
	return err
}

func (r *Replacement) install(ctx context.Context, name string, open directoryOpener, expectedID *GenerationID, startup, reuse bool,
	selectAndInstall func(func() error, func() Generation) error,
) (_ Generation, _ bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.catalog
	if c == nil {
		return Generation{}, false, os.ErrClosed
	}
	c.replace.Lock()
	defer c.replace.Unlock()
	if c.closed {
		return Generation{}, false, os.ErrClosed
	}
	if c.current != nil && c.current.publicationLock != nil {
		return Generation{}, false, syscall.EWOULDBLOCK
	}
	if startup && c.current != nil {
		return Generation{}, false, errors.New("startup generation already installed")
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	dir, info, err := open()
	if err != nil {
		return Generation{}, false, err
	}
	installed := false
	defer func() {
		if !installed {
			err = errors.Join(err, dir.Close())
		}
	}()
	var lock *os.File
	if selectAndInstall == nil {
		lock, err = checkpoint.LockPublication(dir, c.events || startup)
		if err != nil {
			return Generation{}, false, err
		}
		defer func() {
			if lock != nil {
				err = errors.Join(err, lock.Close())
			}
		}()
		if err := checkpoint.CheckPublication(dir); err != nil {
			return Generation{}, false, err
		}
	}
	options := validationOptions{
		budget: c.budget, search: true, events: c.events, projector: c.projector, eventCache: c.eventCache,
	}
	if cache := c.mapping.cache; cache != nil {
		options.eventDir, options.eventCache = cache.dir, nil
	}
	var next *generation
	verification := trace.StartRegion(ctx, "checkpoint.verify-successor")
	if reuse {
		next, err = loadAppendSuccessor(ctx, dir, info, name, options, c.current)
	}
	if err == nil && next == nil {
		next, _, err = loadGeneration(ctx, dir, name, options)
	}
	verification.End()
	if err != nil {
		return Generation{}, false, err
	}
	defer func() {
		if !installed {
			next.releaseRequestIndexes()
		}
	}()
	if expectedID != nil && next.info.ID != *expectedID {
		return Generation{}, false, fmt.Errorf("%w: generation manifest identity changed", ErrIntegrity)
	}
	next.dirInfo = info
	var noSpace bool
	pin := func() error {
		var pinErr error
		noSpace, pinErr = next.registerPin(ctx)
		if startup && noSpace {
			return nil
		}
		return pinErr
	}
	defer func() {
		if !installed && next.pin != nil {
			err = errors.Join(err, unlinkPin(dir, next.pin.Name()), next.pin.Close())
		}
	}()
	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	var prev *generation
	install := func() Generation {
		c.mu.Lock()
		defer c.mu.Unlock()
		if noSpace {
			next.publicationLock, lock = lock, nil
		}
		next.refs.Store(1)
		next.charge = r.charge
		r.catalog, r.charge = nil, nil
		prev, c.current = c.current, next
		if c.mapping.cache != nil {
			c.mapping.segments = nil // The successor's sidecars were loaded during validation.
			c.mapping.count = next.info.EventSegments
		}
		installed = true
		return next.info
	}
	if selectAndInstall != nil {
		err = selectAndInstall(pin, install)
		if !installed {
			if err == nil {
				err = errors.New("prepared generation was not installed")
			}
			return Generation{}, false, err
		}
	} else {
		if err := pin(); err != nil {
			return Generation{}, false, err
		}
		if err := ctx.Err(); err != nil {
			return Generation{}, false, err
		}
		install()
	}
	if prev != nil {
		c.trackSuperseded(prev, next)
		err = errors.Join(err, prev.release())
	}
	return next.info, noSpace, err
}

// loadAppendSuccessor checks for an unchanged prefix of segments followed by
// new segments containing only the newly covered ordinals. The caller holds
// the catalog replace lock and the publisher has verified the predecessor
// bytes in this directory. Returns nil for a layout that requires a full walk.
func loadAppendSuccessor(ctx context.Context, dir *os.File, info os.FileInfo, name string,
	options validationOptions, prev *generation,
) (_ *generation, err error) {
	if prev == nil || !os.SameFile(info, prev.dirInfo) || options.eventCache != nil || options.eventDir != nil ||
		options.projector.MappingIdentity() != prev.projector.MappingIdentity() {
		return nil, nil
	}
	m, id, err := readManifest(dir, name)
	if err != nil {
		return nil, err
	}
	base := prev.info.Boundary
	if m.Advance == nil || m.Advance.Generation != hex.EncodeToString(prev.info.ID[:]) ||
		m.Advance.CoveredOffset != base.CoveredOffset || m.Advance.NextOrdinal != base.NextOrdinal ||
		len(m.Segments) <= len(prev.segments) || m.NextOrdinal-base.NextOrdinal > ordinalsPerPage {
		return nil, nil
	}
	for i := range prev.segments {
		if m.Segments[i].Name != prev.segments[i].name {
			return nil, nil
		}
	}
	g := &generation{
		dir: dir, drained: make(chan struct{}), segments: make([]segment, len(m.Segments)),
		projector: options.projector, stagingBudget: options.budget, info: prev.info,
	}
	g.info.ID, g.info.Drained = id, g.drained
	g.info.Boundary = Boundary{CoveredOffset: m.CoveredOffset, NextOrdinal: m.NextOrdinal}
	keep := false
	defer func() {
		if !keep {
			g.releaseRequestIndexes()
		}
	}()
	var maxSize, reusedSearchBudget int
	for i, meta := range m.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sum, ok := parseDigest(meta.SHA256)
		if !ok {
			return nil, corrupt(meta.Name, "invalid segment checksum")
		}
		s := &g.segments[i]
		if i >= len(prev.segments) {
			*s = segment{name: meta.Name, digest: sum}
			maxSize = max(maxSize, int(meta.Size))
			continue
		}
		old := &prev.segments[i]
		if old.digest != sum || meta.Size != old.stat.Size() || meta.CheckBlock(old.block.Info) != nil {
			return nil, corrupt(meta.Name, "successor changed shared segment metadata")
		}
		f, stat, err := openRegular(dir, meta.Name)
		if err != nil {
			return nil, segmentError(meta.Name, err)
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		if !sameSegment(old.stat, stat) {
			return nil, corrupt(meta.Name, "shared segment file changed")
		}
		for _, index := range []struct {
			dir  *os.File
			name string
			stat os.FileInfo
		}{
			{old.events.dir, old.name + eventIndexSuffix, old.events.stat},
			{old.events.projection.dir, old.events.projection.name, old.events.projection.stat},
		} {
			if index.stat == nil {
				continue
			}
			f, stat, err := openRegular(index.dir, index.name)
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil // Rebuild a missing derived index through full validation.
			}
			if err != nil {
				return nil, segmentError(index.name, err)
			}
			if err := f.Close(); err != nil {
				return nil, err
			}
			if !sameSegment(index.stat, stat) {
				return nil, nil
			}
		}
		*s = *old
		s.requests = shareSegmentRequests(old.requests)
		var short, long int
		for _, summary := range s.search {
			short += summary.filter.BitmapBytes()
			if summary.long != nil {
				long += store.LongByteGramFilterBytes
			}
		}
		reusedSearchBudget += max(short, long/2)
		if s.events.dir == prev.dir {
			s.events.dir = dir
		}
		if s.events.projection.dir == prev.dir {
			s.events.projection.dir = dir
		}
	}
	first := len(prev.segments)
	searchBudget := min(generationSearchBitmapLimit/len(m.Segments),
		max(0, generationSearchBitmapLimit-reusedSearchBudget)/(len(m.Segments)-first))
	builder := segmentIndexBuilder{
		dir: dir, nextOrdinal: m.NextOrdinal, events: options.events, projector: options.projector,
		budget: options.budget, eventDir: options.eventDir, requests: options.search,
	}
	if err := verifyAppendSegments(ctx, g.segments[first:], m.Segments[first:], builder, maxSize, searchBudget, base.NextOrdinal); err != nil {
		return nil, err
	}

	total := base.NextOrdinal
	for i := first; i < len(g.segments); i++ {
		s := &g.segments[i]
		count := s.block.Info.Rows
		total += uint64(count)
		if s.events.count != 0 {
			g.info.EventSegments++
		}
		g.info.MaxLineBytes = max(g.info.MaxLineBytes, s.maxLineBytes)
		if g.info.PackedRows == 0 && s.block.Info.PackedRows != 0 {
			g.info.RestartBytes += checkpoint.PackedScratchBytes
		}
		g.info.DictionaryRows += uint64(s.block.Info.DictionaryRows)
		g.info.PackedRows += uint64(s.block.Info.PackedRows)
		g.info.DecodedBytes += uint64(s.block.Info.DecodedSize)
		g.info.StoredBytes += uint64(s.stat.Size())
		g.info.RestartBytes += s.block.RestartBytes()
	}
	if total != m.NextOrdinal {
		return nil, fmt.Errorf("%w: checkpoint row count differs from manifest", ErrIntegrity)
	}
	keep = true
	return g, nil
}

// Large advances spend most of their preparation time building independent
// indexes. Allow one extra scratch buffer and index builder for those jobs.
// Workers write distinct sidecars. They join before the catalog can select
// the successor or release any of its resources.
func verifyAppendSegments(ctx context.Context, segments []segment, metas []checkpoint.Segment,
	builder segmentIndexBuilder, maxSize, searchBudget int, base uint64,
) error {
	bitmapSize := (builder.nextOrdinal - base + 7) / 8
	prepare := func(ctx context.Context, segments []segment, metas []checkpoint.Segment, ordinals []byte) error {
		builder := builder
		data := make([]byte, maxSize)
		for i, meta := range metas {
			if err := ctx.Err(); err != nil {
				return err
			}
			s := &segments[i]
			b := data[:meta.Size]
			if err := builder.prepare(ctx, s, meta, b, true, searchBudget); err != nil {
				return err
			}
			builder.reset()
			if s.first < base {
				return corrupt(meta.Name, "new segment overlaps predecessor ordinals")
			}
			if err := verifyAppendOrdinals(ctx, s, b, &builder.scratch, ordinals, base, builder.requests); err != nil {
				return err
			}
			if builder.requests && s.block.Info.Rows > 1 {
				if err := s.checkIdentity(builder.dir); err != nil {
					return err
				}
			}
		}
		return nil
	}
	first := make([]byte, bitmapSize)
	if len(segments) < 8 || builder.nextOrdinal-base < 64<<10 || runtime.GOMAXPROCS(0) < 4 {
		return prepare(ctx, segments, metas, first)
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	second := make([]byte, bitmapSize)
	split := len(segments) / 2
	done := make(chan error, 1)
	go func() {
		err := prepare(workCtx, segments[split:], metas[split:], second)
		if err != nil {
			cancel()
		}
		done <- err
	}()
	err := prepare(workCtx, segments[:split], metas[:split], first)
	if err != nil {
		cancel()
	}
	if err := errors.Join(err, <-done); err != nil {
		return err
	}
	// Independently decode sparse ordinal runs before comparing the
	// bounded bitmaps. A bit set in both halves is a duplicate even if
	// the segment count and ordinal bounds match the manifest.
	for i := range first {
		if first[i]&second[i] != 0 {
			return fmt.Errorf("%w: duplicate append ordinal across successor segments", ErrIntegrity)
		}
	}
	return ctx.Err()
}

func verifyAppendOrdinals(ctx context.Context, s *segment, data []byte, scratch *checkpoint.BlockScratch,
	bitmap []byte, base uint64, watch bool,
) error {
	const maxRanges = 32
	watch = watch && s.block.Info.Rows > 1
	if s.dense {
		for ord := s.first; ord <= s.last; ord++ {
			if !markOrdinal(bitmap, ord-base) {
				return corrupt(s.name, "duplicate append ordinal")
			}
		}
		if watch {
			// Validation has proved that timestamps and consecutive ordinals
			// advance in the same row order. The verified seek points bound
			// each watch range without decoding those rows a second time.
			stride := (len(s.points) + maxRanges - 1) / maxRanges
			s.watch = make([]watchOrdinalRange, 0, (len(s.points)+stride-1)/stride)
			for i := 0; i < len(s.points); i += stride {
				point := s.points[i]
				last := s.last
				if i+stride < len(s.points) {
					last = s.points[i+stride].key.Ordinal - 1
				}
				s.watch = append(s.watch, watchOrdinalRange{start: point.position, first: point.key.Ordinal, last: last})
			}
		}
		return nil
	}

	// The validation walk already checked this buffer's row count and
	// bounds. Use one cursor pass for both sparse ordinal verification
	// and the live-watch index, without rereading the installed block.
	var ranges []watchOrdinalRange
	if watch {
		ranges = make([]watchOrdinalRange, 0, min(maxRanges, s.block.Info.Rows))
	}
	target := (s.block.Info.DecodedSize + maxRanges - 1) / maxRanges
	size := 0
	cursor := s.block.Cursor(bytes.NewReader(data), s.block.Start())
	for i := range s.block.Info.Rows {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		start := cursor.Position()
		row, err := cursor.Next(scratch)
		if err != nil {
			return segmentError(s.name, err)
		}
		if !markOrdinal(bitmap, row.Ordinal-base) {
			return corrupt(s.name, "duplicate append ordinal")
		}
		if watch {
			_, skip := start.Coordinates()
			if len(ranges) == 0 || (skip == 0 && size >= target && len(ranges) < cap(ranges)) {
				ranges = append(ranges, watchOrdinalRange{start: start, first: row.Ordinal, last: row.Ordinal})
				size = 0
			}
			r := &ranges[len(ranges)-1]
			r.first, r.last = min(r.first, row.Ordinal), max(r.last, row.Ordinal)
			size += row.LineBytes + 24 // Raw block row header.
		}
	}
	s.watch = ranges
	s.dense = s.last-s.first == uint64(s.block.Info.Rows-1)
	return ctx.Err()
}

// Each generation keeps its own allowance for the immutable backing. If
// overlapping pins exhaust the optional allowance, exact request scans work.
func shareSegmentRequests(s segmentRequests) segmentRequests {
	n := int64(cap(s.entries))
	if liveRequestEntries.Add(n) > maxLiveRequestEntries {
		liveRequestEntries.Add(-n)
		return segmentRequests{}
	}
	n = int64(cap(s.cache))
	if liveCachedRequests.Add(n) > maxLiveCachedRequests {
		liveCachedRequests.Add(-n)
		s.cache = nil
	}
	return s
}
