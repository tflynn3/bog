package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/trace"
	"strings"
	"syscall"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	eventIndexSuffix = ".events"
	eventStageSuffix = ".events.tmp"
	eventVersion     = ingest.EventIndexVersion + ingest.AuditProjectionVersion
	eventDigestEnd   = len(eventVersion) + sha256.Size
	eventHeaderSize  = eventDigestEnd + sha256.Size
)

// The version, segment digest, mapping identity, ordered fixed-width postings,
// and final SHA-256 form a disposable sidecar. The original manifest and
// segments remain the only retained authority and backup inputs.
type segmentEvents struct {
	dir        *os.File
	stat       os.FileInfo
	count      int
	projection projectedIndex
}

// segmentIndexBuilder reuses decode scratch and postings across segments.
type segmentIndexBuilder struct {
	dir             *os.File
	budget          *checkpoint.Budget
	nextOrdinal     uint64
	events          bool
	requests        bool
	projector       *ingest.EventProjector
	project         ingest.ProjectionBatch
	cache           func() (*os.File, error)
	eventDir        *os.File
	scratch         checkpoint.BlockScratch
	postings        []ingest.Posting
	projections     []projectedRow
	largeKey        bool
	archiveIndexes  bool
	indexFallback   bool
	rawIndexScratch [rawIndexHeader + rawIndexMaxBytes + sha256.Size]byte
	codec           projectionCodec
	appendBase      uint64
	appendOrdinals  []byte // Optional ordinal bitmap for this successor worker.
}

// prepare validates the source before considering its derived sidecar. A
// generation install always walks the rows for query and ordinal metadata.
// Successor preparation only needs that walk when rebuilding the sidecar.
func (b *segmentIndexBuilder) prepare(ctx context.Context, s *segment, meta checkpoint.Segment, data []byte, walkRows bool, searchBudget int) error {
	if err := s.openVerifiedBlock(b.dir, meta, data); err != nil {
		return err
	}
	return b.prepareVerified(ctx, s, data, walkRows, searchBudget)
}

func (b *segmentIndexBuilder) prepareVerified(ctx context.Context, s *segment, data []byte, walkRows bool, searchBudget int) error {
	rawIndex, err := b.prepareRawIndex(s, &searchBudget)
	if err != nil {
		return segmentError(s.name, err)
	}
	var rebuildEvents bool
	eventDir := b.dir
	if b.events {
		if b.eventDir != nil {
			eventDir = b.eventDir
		}
		valid, err := b.loadDerived(ctx, s, eventDir)
		if err != nil {
			return segmentError(s.name, err)
		}
		if !valid && b.cache != nil {
			eventDir, err = b.cache()
			if err != nil {
				return segmentError(s.name, err)
			}
			valid, err = b.loadDerived(ctx, s, eventDir)
			if err != nil {
				return segmentError(s.name, err)
			}
		}
		rebuildEvents = !valid
	}
	if walkRows || rebuildEvents {
		if err := b.index(ctx, s, data, rebuildEvents, searchBudget, rawIndex); err != nil {
			return err
		}
	}
	if rebuildEvents {
		if trace.IsEnabled() {
			trace.Logf(ctx, "checkpoint.derived-index", "rows=%d projections=%d postings=%d", s.block.Info.Rows, len(b.projections), len(b.postings))
		}
		if err := b.writeDerived(ctx, s, eventDir); err != nil {
			return segmentError(s.name, err)
		}
	}
	if b.archiveIndexes && s.cold && s.events.projection.stat != nil {
		if err := s.events.projection.persistDirectory(ctx, s, b.budget); err != nil && !b.maySkipIndex(err) {
			return segmentError(s.name, err)
		}
	}
	return b.finishRawIndex(ctx, s, rawIndex)
}

func (b *segmentIndexBuilder) loadDerived(ctx context.Context, s *segment, dir *os.File) (bool, error) {
	identity := b.projector.MappingIdentity()
	compact := s.block.Info.Rows > legacyEventRows
	name := s.name + eventIndexSuffix
	if !compact {
		valid, err := s.loadEvents(ctx, dir, b.nextOrdinal, s.eventHeader(identity))
		if err != nil || !valid {
			return false, err
		}
		name = s.name + projectedSuffix
	}
	index, err := s.loadProjected(ctx, dir, name, identity, b.nextOrdinal, &b.codec, compact)
	if err != nil || index.stat == nil {
		return false, err
	}
	s.events.projection = index
	if compact {
		s.events.dir, s.events.stat, s.events.count = dir, index.stat, index.postings
	}
	return true, nil
}

func (b *segmentIndexBuilder) writeDerived(ctx context.Context, s *segment, dir *os.File) error {
	if s.block.Info.Rows <= legacyEventRows {
		if s.events.stat == nil || s.events.dir != dir || s.events.count != len(b.postings) {
			s.events = segmentEvents{}
			if err := s.writeEvents(ctx, dir, b.budget, s.eventHeader(b.projector.MappingIdentity()), b.postings); err != nil {
				return err
			}
		}
		return b.writeProjected(ctx, s, dir, s.name+projectedSuffix, s.name+projectedStageSuffix, false)
	}
	s.events = segmentEvents{}
	if err := b.writeProjected(ctx, s, dir, s.name+eventIndexSuffix, s.name+eventStageSuffix, true); err != nil {
		return err
	}
	p := &s.events.projection
	if p.stat != nil {
		s.events.dir, s.events.stat, s.events.count = dir, p.stat, p.postings
	}
	return nil
}

func (b *segmentIndexBuilder) reset() {
	clear(b.projections)
	b.projections = b.projections[:0]
	b.postings = b.postings[:0]
	b.largeKey = false
}

func (b *segmentIndexBuilder) addEvent(pos checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) {
	if event, ok := b.project.Project(b.projector, string(line)); ok {
		if event.ClassUID == ingest.Authentication && len(event.User) > projectedInlineText ||
			event.ClassUID == ingest.HTTPActivity && len(event.Path) > projectedInlineText ||
			event.ClassUID == ingest.ProcessActivity && len(event.CommandLine) > projectedInlineText {
			b.largeKey = true
		}
		id := uint32(len(b.projections))
		b.projections = append(b.projections, projectedRow{key: Position{row.Time, row.Ordinal}, at: pos, event: event})
		offset, skip := pos.Coordinates()
		start := len(b.postings)
		b.postings = event.AppendPostings(b.postings, row.Time, row.Ordinal, offset, skip, id)
		for i := range b.postings[start:] {
			selector := uint32(i)
			if b.postings[start+i].Key&ingest.SourceIPKeyBit != 0 {
				selector = ingest.SourceIPSelector
			}
			b.postings[start+i].Check = id<<3 | selector
		}
	}
}

func (s *segment) eventHeader(mappingIdentity [sha256.Size]byte) [eventHeaderSize]byte {
	var b [eventHeaderSize]byte
	copy(b[:], eventVersion)
	copy(b[len(eventVersion):eventDigestEnd], s.digest[:])
	copy(b[eventDigestEnd:], mappingIdentity[:])
	return b
}

func (s *segment) loadEvents(ctx context.Context, dir *os.File, nextOrdinal uint64, header [eventHeaderSize]byte) (_ bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	name := s.name + eventIndexSuffix
	f, stat, err := openRegular(dir, name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	payload := stat.Size() - int64(eventHeaderSize) - sha256.Size
	if payload < 0 || payload%ingest.PostingSize != 0 || payload/ingest.PostingSize > ingest.MaxEventPostings*int64(s.block.Info.Rows) {
		return false, nil
	}
	var b [eventHeaderSize]byte
	if _, err := io.ReadFull(f, b[:]); err != nil {
		return false, err
	}
	if b != header {
		return false, nil
	}
	h := sha256.New()
	_, _ = h.Write(b[:]) // hash.Hash.Write never returns an error.
	var chunk [ingest.PostingSize * 128]byte
	var previous ingest.Posting
	for at := int64(0); at < payload; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		block := chunk[:min(int64(len(chunk)), payload-at)]
		if _, err := io.ReadFull(f, block); err != nil {
			return false, err
		}
		for i := 0; i < len(block); i += ingest.PostingSize {
			p := ingest.DecodePosting(block[i:])
			if (i != 0 || at != 0) && ingest.CompareIndex(previous, p) >= 0 ||
				p.Nanos >= 1_000_000_000 || p.Time().Before(s.block.Info.MinTime) || p.Time().After(s.block.Info.MaxTime) ||
				int64(p.Offset) >= s.stat.Size() || p.Ordinal >= nextOrdinal {
				return false, nil
			}
			previous = p
		}
		_, _ = h.Write(block)
		at += int64(len(block))
	}
	var sum [sha256.Size]byte
	if _, err := io.ReadFull(f, sum[:]); err != nil {
		return false, err
	}
	if !bytes.Equal(sum[:], h.Sum(nil)) {
		return false, nil
	}
	s.events = segmentEvents{dir: dir, stat: stat, count: int(payload / ingest.PostingSize)}
	return true, nil
}

func (s *segment) writeEvents(ctx context.Context, dir *os.File, budget *checkpoint.Budget, header [eventHeaderSize]byte, rows []ingest.Posting) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	stage, final := s.name+eventStageSuffix, s.name+eventIndexSuffix
	if len(rows) == 0 {
		// Empty segments need no sidecar or filesystem data blocks.
		removed, err := removeEventArtifact(dir, final)
		if removed {
			err = errors.Join(err, dir.Sync())
		}
		return err
	}
	err = publishIndex(ctx, dir, final, stage, budget, func(writer io.Writer) error {
		if err := writeProjectionBytes(writer, header[:]); err != nil {
			return err
		}
		ingest.SortPostings(rows)
		for i := range rows {
			rows[i].Check = 0 // The legacy retained format leaves this field unused.
		}
		return ingest.WritePostings(writer, rows)
	})
	if err != nil {
		return err
	}
	f, stat, err := openRegular(dir, final)
	if err != nil {
		return err
	}
	s.events = segmentEvents{dir: dir, stat: stat, count: len(rows)}
	return f.Close()
}

func publishIndex(ctx context.Context, dir *os.File, final, stage string, budget *checkpoint.Budget, write func(io.Writer) error) (err error) {
	if _, err := removeEventArtifact(dir, stage); err != nil {
		return err
	}
	fd, err := openat(int(dir.Fd()), stage, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), stage)
	dst := eventStageWriter{ctx: ctx, file: f, budget: budget}
	defer dst.release()
	defer func() {
		if err != nil {
			removed, cleanupErr := removeEventArtifact(dir, stage)
			err = errors.Join(err, cleanupErr)
			if removed {
				err = errors.Join(err, dir.Sync())
			}
		}
	}()
	err = func() (err error) {
		defer func() { err = errors.Join(err, f.Close()) }()
		if err := f.Chmod(0600); err != nil {
			return err
		}
		h := sha256.New()
		if err := write(io.MultiWriter(&dst, h)); err != nil {
			return err
		}
		if err := writeProjectionBytes(&dst, h.Sum(nil)); err != nil {
			return err
		}
		return f.Sync()
	}()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := renameat(int(dir.Fd()), stage, final); err != nil {
		return err
	}
	return dir.Sync()
}

// The sidecar is staged a page at a time. Charge the encoded bytes before
// each write and hold the charges through publication or stage cleanup.
type eventStageWriter struct {
	ctx     context.Context
	file    *os.File
	budget  *checkpoint.Budget
	charges []*checkpoint.Reservation
}

func (w *eventStageWriter) Write(data []byte) (int, error) {
	if w.budget != nil {
		charge, err := w.budget.Reserve(w.ctx, checkpoint.StagingBytes, uint64(len(data)))
		if err != nil {
			return 0, err
		}
		w.charges = append(w.charges, charge)
	}
	return w.file.Write(data)
}

func (w *eventStageWriter) release() {
	for _, charge := range w.charges {
		charge.Release()
	}
}

func removeEventArtifact(dir *os.File, name string) (bool, error) {
	f, _, err := openRegular(dir, name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	err = unlinkat(int(dir.Fd()), name)
	return err == nil, errors.Join(err, f.Close())
}

// PruneEventIndexes reclaims stage files and sidecars whose segments have
// drained and been reclaimed. Call under the runtime directory owner's lock.
func PruneEventIndexes(ctx context.Context, dir *os.File) error {
	return pruneIndexes(ctx, dir, dir, true, false)
}

func pruneEventIndexes(ctx context.Context, dir, source *os.File) error {
	return pruneIndexes(ctx, dir, source, true, false)
}

// PruneArchiveIndexes reclaims indexes left by interrupted sealing and
// optionally reclaims retired event sidecars in the same directory pass.
func PruneArchiveIndexes(ctx context.Context, dir *os.File, events bool) error {
	return pruneIndexes(ctx, dir, dir, events, true)
}

func pruneIndexes(ctx context.Context, dir, source *os.File, events, archives bool) (err error) {
	scan, _, err := openPinnedDirectory(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, scan.Close()) }()
	dirty := false
	defer func() {
		if dirty {
			err = errors.Join(err, dir.Sync())
		}
	}()
	for {
		entries, readErr := scan.ReadDir(64)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := entry.Name()
			base, stage := indexArtifact(name, events, archives)
			if !validSegmentName(base) {
				continue
			}
			if !stage {
				f, _, err := openRegular(source, base)
				if err == nil {
					if err := f.Close(); err != nil {
						return err
					}
					continue
				}
				if !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
			removed, err := removeEventArtifact(dir, name)
			dirty = dirty || removed
			if err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

type eventSegmentSource struct {
	seg       *segment
	dir       *os.File
	indexDir  *os.File
	indexStat os.FileInfo
}

func (s eventSegmentSource) ReadAt(b []byte, off int64) (n int, err error) {
	f, stat, err := openRegular(s.indexDir, s.seg.name+eventIndexSuffix)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if !sameSegment(s.indexStat, stat) {
		return 0, corrupt(s.seg.name, "event index changed after acquisition")
	}
	return f.ReadAt(b, off)
}

func (s eventSegmentSource) load(p ingest.Posting, work *store.QueryWork, scratch *checkpoint.BlockScratch) (store.Row, error) {
	source := segmentSource{seg: s.seg, dir: s.dir}
	cur := s.seg.block.Cursor(&source, s.seg.block.PositionAt(p.Offset, p.Aux))
	return readEventLine(s.seg.name, &cur, p, work, scratch, nil)
}

func readEventLine(segment string, cur *checkpoint.BlockCursor, p ingest.Posting, work *store.QueryWork, scratch *checkpoint.BlockScratch, buffer []byte) (store.Row, error) {
	if err := work.Charge(1); err != nil {
		return store.Row{}, err
	}
	row, err := cur.Next(scratch)
	if err != nil {
		return store.Row{}, err
	}
	if row.Ordinal != p.Ordinal || !row.Time.Equal(p.Time()) {
		return store.Row{}, corrupt(segment, "event locator row changed")
	}
	if err := work.Charge(uint64(row.LineBytes)); err != nil {
		return store.Row{}, err
	}
	if len(buffer) < row.LineBytes {
		buffer = make([]byte, row.LineBytes)
	}
	data := buffer[:row.LineBytes]
	if err := cur.ReadLine(data); err != nil {
		return store.Row{}, err
	}
	return store.Row{TS: row.Time, Line: string(data)}, nil
}

// EventCandidateScanBytes bounds the posting and raw read workspace for the
// pinned range. Callers account for any selected locators they keep. Only an
// exhaustive ordered merge keeps cursors for all eligible runs.
func (r *Reader) EventCandidateScanBytes(start, end time.Time, keepRuns bool) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return eventCandidateScanBytes(r.gen, r.mapping, start, end, keepRuns)
}

// EventCandidateScanBytes estimates the same bound from the current
// generation without acquiring a pin.
func (c *Catalog) EventCandidateScanBytes(start, end time.Time, keepRuns bool) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return eventCandidateScanBytes(c.current, c.mapping, start, end, keepRuns)
}

func eventCandidateScanBytes(g *generation, mapping mappingEvents, start, end time.Time, keepRuns bool) uint64 {
	// Shared posting and locator decoders, page offsets and states, and
	// a raw codec with space for reloaded dictionaries and templates.
	n := uint64(2*projectionDecodeScratchBytes + checkpoint.PackedScratchBytes + (512 << 10) +
		2*projectionDirectoryWindowPages*projectedPageEntryBytes)
	if g == nil || !start.Before(end) {
		return n
	}
	var restarts uint64
	var remote bool
	var remoteIndexBytes uint64
	var lineBytes, recordBytes int
	for i := range g.segments {
		s := &g.segments[i]
		if s.hi.Before(start) || !s.lo.Before(end) {
			continue
		}
		if s.remote != nil {
			remote = true
			remoteIndexBytes = max(remoteIndexBytes, s.remote.searchScanBytes())
			restarts = max(restarts, s.block.RestartBytes())
			lineBytes = max(lineBytes, s.maxLineBytes)
			if keepRuns {
				// A parked decoder also retains its reconstructed block prefix.
				n += s.block.RestartBytes() + uint64(s.remote.layout.Start)*4 + 2048
			}
			continue
		}
		events := mapping.segment(s, i)
		if events.count == 0 {
			continue
		}
		restarts = max(restarts, s.block.RestartBytes())
		lineBytes = max(lineBytes, s.maxLineBytes)
		recordBytes = max(recordBytes, events.projection.maxRecordBytes)
		if keepRuns {
			// Cursor, closures and the short-window posting array.
			n += 1152
		}
	}
	// One raw line, including reconstruction and legacy projection copies,
	// and one typed record, including temporary text-table read buffers.
	if remote {
		n += ArchiveRangeSize + checkpoint.PackedScratchBytes + remoteIndexBytes
	}
	return n + restarts + 4*uint64(lineBytes) + 3*uint64(recordBytes)
}

// EventCandidateRuns visits indexed segments overlapping the request. The
// caller keeps the Reader pinned, consumes runs serially with the same work
// meter, and closes scratch after the last use.
func (r *Reader) EventCandidateRuns(ctx context.Context, start, end time.Time, work *store.QueryWork,
	scratch *EventCandidateScratch, visit func(ingest.EventRun) error,
) error {
	return r.eventCandidateRuns(ctx, start, end, eventRunPlan{}, work, scratch, visit)
}

// EventQueryRuns supplies candidates for a posting key and a time range.
// Dense class scans can use a verified key range, and short HTTP path
// windows can compare projected keys directly.
func (r *Reader) EventQueryRuns(ctx context.Context, start, end time.Time, key uint64, filter ingest.EventFilter, work *store.QueryWork,
	scratch *EventCandidateScratch, visit func(ingest.EventRun) error,
) error {
	return r.eventCandidateRuns(ctx, start, end, eventRunPlan{key: key, projected: &filter}, work, scratch, visit)
}

// ExactFieldEventRuns supplies only the retained ranges for an ExactFieldKey.
// Small legacy segments seek their original fixed-width posting file.
func (r *Reader) ExactFieldEventRuns(ctx context.Context, start, end time.Time, key uint64, work *store.QueryWork,
	scratch *EventCandidateScratch, visit func(ingest.EventRun) error,
) error {
	return r.eventCandidateRuns(ctx, start, end, eventRunPlan{key: key, exact: true}, work, scratch, visit)
}

type eventRunPlan struct {
	key       uint64
	exact     bool
	projected *ingest.EventFilter
	remote    *ingest.OCSFFilter
}

// FilteredEventRuns chooses a local posting plan and passes the complete
// filter to archived runs. The caller verifies the exact predicates on each
// candidate and consumes it while the same Reader remains pinned.
func (r *Reader) FilteredEventRuns(ctx context.Context, start, end time.Time, filter ingest.OCSFFilter, limited bool,
	work *store.QueryWork, scratch *EventCandidateScratch, visit func(uint64, ingest.EventRun) error,
) error {
	plan := eventRunPlan{remote: &filter}
	if filter.SourceIP == "" {
		plan.key, plan.exact = filter.ExactFieldKey()
		classRange := limited && (filter.ClassUID == ingest.ProcessActivity ||
			filter.ClassUID == ingest.Authentication && filter.Status == 0)
		httpPath := filter.ClassUID == ingest.HTTPActivity && filter.Path != ""
		if classRange || httpPath {
			plan.projected = &filter.EventFilter
		}
	}
	if !plan.exact {
		plan.key = filter.IndexKey()
	}
	return r.eventCandidateRuns(ctx, start, end, plan, work, scratch, func(run ingest.EventRun) error {
		return visit(plan.key, run)
	})
}

func (r *Reader) eventCandidateRuns(ctx context.Context, start, end time.Time, plan eventRunPlan, work *store.QueryWork,
	scratch *EventCandidateScratch, visit func(ingest.EventRun) error,
) error {
	r.mu.Lock()
	g := r.gen
	if g == nil {
		r.mu.Unlock()
		return os.ErrClosed
	}
	if !r.deadline.IsZero() && !time.Now().Before(r.deadline) {
		r.mu.Unlock()
		return &ExpiredError{ID: r.info.ID}
	}
	mapping := r.mapping
	projector := g.projector
	if mapping.cache != nil {
		projector = mapping.cache.projector
	}
	r.mu.Unlock()
	key, filter := plan.key, plan.projected
	var remote *remoteEventScan
	for i := range g.segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		s := &g.segments[i]
		if s.hi.Before(start) || !s.lo.Before(end) {
			continue
		}
		if s.remote != nil {
			if remote == nil {
				remote = &remoteEventScan{cache: archiveReadCache{ctx: ctx, work: work}, scratch: checkpoint.NewIndexedBlockScratch(work)}
				remote.pruner = remoteEventPruner{mapping: projector.MappingIdentity(), filter: plan.remote}
			}
			if err := visit(remote.eventRun(g.dir, s, end)); err != nil {
				return err
			}
			continue
		}
		events := mapping.segment(s, i)
		if events.count == 0 {
			continue
		}
		source := eventSegmentSource{seg: s, dir: g.dir}
		run := ingest.EventRun{
			Reader: eventSegmentSource{seg: s, indexDir: events.dir, indexStat: events.stat},
			Base:   int64(eventHeaderSize),
			Count:  events.count,
		}
		run.Load = func(p ingest.Posting, work *store.QueryWork) (store.Row, error) {
			return scratch.raw.loadExact(source, p, work)
		}
		if events.projection.postings != 0 {
			postings := projectedPostings{index: &events.projection, segment: s, scratch: scratch, work: work, next: g.info.Boundary.NextOrdinal}
			if plan.exact {
				r, err := postings.exactRange(key)
				if err != nil {
					return fmt.Errorf("search segment %s: %w", s.name, err)
				}
				if r.count == 0 {
					continue
				}
				postings.restrictToRange(&run, r)
				run.Load = func(p ingest.Posting, work *store.QueryWork) (store.Row, error) {
					return scratch.raw.loadCached(source, p, work)
				}
			} else {
				run.SeekKey = postings.seek
				run.ReadCandidate = postings.readCandidate
				run.Project = postings.project
				run.ReadPosting = postings.readPosting
				// The dense range directory also groups authentication
				// and process class postings. Its verified boundaries
				// let a class scan avoid recovering keys from mixed pages.
				if filter != nil && events.projection.dense &&
					(filter.ClassUID == ingest.Authentication || filter.ClassUID == ingest.ProcessActivity) {
					r, err := postings.exactRange(key)
					if err != nil {
						return fmt.Errorf("search segment %s: %w", s.name, err)
					}
					if r.count != 0 {
						postings.scanRange = true
						postings.restrictToRange(&run, r)
						run.SeekKey = postings.classSeek(r)
						run.Load = func(p ingest.Posting, work *store.QueryWork) (store.Row, error) {
							return scratch.raw.loadRange(source, p, work)
						}
					}
				}
				// Dense indexes always have inline posting keys. Explicit-key
				// indexes can also use the time path when they have no text table.
				if filter != nil && filter.ClassUID == ingest.HTTPActivity &&
					(events.projection.dense || events.projection.textCount() == 0) {
					if err := postings.pruneByTime(ctx, &run, key, *filter, start, end); err != nil {
						return fmt.Errorf("search segment %s: %w", s.name, err)
					}
					if run.Count == 0 {
						continue
					}
				}
			}
		}
		if err := visit(run); err != nil {
			return fmt.Errorf("search segment %s: %w", s.name, err)
		}
	}
	return nil
}

func indexArtifact(name string, events, archives bool) (base string, staged bool) {
	if archives {
		if base, ok := strings.CutSuffix(name, rawIndexStageSuffix); ok {
			return base, true
		}
		if base, ok := strings.CutSuffix(name, rawIndexSuffix); ok {
			return base, false
		}
	}
	if events {
		for _, suffix := range [...]string{eventStageSuffix, projectedStageSuffix, projectionDirectoryStage} {
			if base, ok := strings.CutSuffix(name, suffix); ok {
				return base, true
			}
		}
		for _, suffix := range [...]string{eventIndexSuffix, projectedSuffix, projectionDirectorySuffix} {
			if base, ok := strings.CutSuffix(name, suffix); ok {
				return base, false
			}
		}
	}
	return "", false
}
