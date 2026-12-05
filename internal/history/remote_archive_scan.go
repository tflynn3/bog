package history

import (
	"context"
	"os"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

type remoteRawSearch struct {
	start time.Time
	grams []uint64
}

func (c *cursor) startRemoteSearch(ctx context.Context, s *segment, ws *remoteSearchWorkspace, search *remoteRawSearch,
	lower Position, strict bool, end time.Time, work *store.QueryWork, scratch *checkpoint.BlockScratch,
) error {
	*c = cursor{source: segmentSource{seg: s, indexed: &ws.reader, page: c.source.page[:0]}, search: search}
	c.decoder = s.block.Cursor(&c.source, s.block.Start())
	return c.seek(ctx, lower, strict, end, searchProbes{}, work, scratch)
}

// cursorSource pins one local handle for sequential replay or opens a
// request-scoped verified reader for the same encoded bytes in object storage.
func (s *segment) cursorSource(ctx context.Context, dir *os.File) (segmentSource, func() error, error) {
	if s.remote != nil {
		return segmentSource{seg: s, remote: &archiveReadCache{ctx: ctx}}, func() error { return nil }, nil
	}
	f, err := s.openCaptured(dir)
	if err != nil {
		return segmentSource{}, nil, err
	}
	return segmentSource{seg: s, dir: dir, pinned: f}, f.Close, nil
}

type remoteEventScan struct {
	cache   archiveReadCache
	indexed remoteSearchWorkspace
	scratch checkpoint.BlockScratch
	last    *checkpoint.BlockCursor
	run     *archiveRun
	point   checkpoint.BlockPosition
	row     checkpoint.BlockRecord
	line    []byte
}

func (scan *remoteEventScan) eventRun(dir *os.File, s *segment, end time.Time, projector *ingest.EventProjector) ingest.EventRun {
	src := segmentSource{seg: s, remote: &scan.cache}
	var probes remoteEventProbes
	if s.remote.search.Bytes != 0 {
		src.indexed = &scan.indexed.reader
		probes, _ = scan.cache.ctx.Value(remoteEventFilterKey{}).(remoteEventProbes)
	}
	mapping := projector.MappingIdentity()
	openIndex := func(work *store.QueryWork) error {
		return scan.indexed.open(scan.cache.ctx, dir, s, work)
	}
	var cur checkpoint.BlockCursor
	var start time.Time
	var group remoteSearchPosition
	return ingest.EventRun{
		Count: int(s.archiveRows),
		SeekKey: func(_ uint64, at time.Time, work *store.QueryWork) (int, error) {
			start, group = at, remoteSearchPosition{}
			if src.indexed != nil {
				cur = s.block.Cursor(&src, s.block.Start())
				return 0, nil
			}
			point, err := s.watchSeek(Position{Time: at}, work)
			if err != nil {
				return 0, err
			}
			cur = s.block.Cursor(&src, point)
			return 0, nil
		},
		ReadCandidate: func(_ int, key uint64, work *store.QueryWork) (ingest.Posting, error) {
			if src.indexed != nil {
				if err := openIndex(work); err != nil {
					return ingest.Posting{}, err
				}
				if group.rows == 0 {
					index := &scan.indexed.index
					at, ok, err := group.selectGroup(scan.cache.ctx, index, start, end, work, func(g *remoteSearchGroup) (bool, error) {
						if index.header.Mapping != mapping {
							return true, nil
						}
						if err := work.Charge(4); err != nil {
							return false, err
						}
						if !g.mayHavePosting(key) {
							return false, nil
						}
						return probes.mayMatch(g, string(index.header.Magic[:]) == remoteSearchLegacyMagic, work)
					})
					if err != nil || !ok {
						return ingest.Posting{Key: key ^ 1}, err
					}
					if cur.Position() != at {
						cur = s.block.Cursor(&src, at)
					}
				}
				group.rows--
			}
			if cur.AtEnd() {
				// A different key ends this synthetic candidate range.
				return ingest.Posting{Key: key ^ 1}, nil
			}
			if err := work.Charge(1); err != nil {
				return ingest.Posting{}, err
			}
			point := cur.Position()
			row, err := cur.Next(&scan.scratch)
			if err != nil {
				return ingest.Posting{}, segmentError(s.name, err)
			}
			scan.last, scan.run, scan.point, scan.row = &cur, s.remote, point, row
			off, skip := point.Coordinates()
			return ingest.Posting{Key: key, Ordinal: row.Ordinal, Seconds: row.Time.Unix(), Nanos: uint32(row.Time.Nanosecond()), Offset: off, Aux: skip}, nil
		},
		Load: func(p ingest.Posting, work *store.QueryWork) (store.Row, error) {
			// Another match may have switched the shared reader to a
			// different run since this cursor decoded its last row. Raw
			// blocks still read the line from the source in ReadLine.
			if src.indexed != nil {
				if err := openIndex(work); err != nil {
					return store.Row{}, err
				}
			}
			point := s.block.PositionAt(p.Offset, p.Aux)
			if scan.last == nil || scan.run != s.remote || scan.point != point {
				cur := s.block.Cursor(&src, point)
				return readEventLine(s.name, &cur, p, work, &scan.scratch, scan.line)
			}
			row, err := watchReadLine(scan.last, scan.row, &scan.line, work)
			return row.Row, err
		},
	}
}

// VisitRemoteProjectedEvents projects required archived originals under the
// same mapping used for the captured local and WAL event sources.
func (r *Reader) VisitRemoteProjectedEvents(ctx context.Context, start, end time.Time, filter ingest.OCSFFilter,
	projector *ingest.EventProjector, work *store.QueryWork, visit func(time.Time, ingest.OCSFEvent) error,
) error {
	return r.withScanGeneration(func(g *generation) error {
		cache := archiveReadCache{ctx: ctx, work: work}
		var indexed remoteSearchWorkspace
		scratch := checkpoint.NewIndexedBlockScratch(work)
		var line []byte
		for i := range g.segments {
			if err := work.Charge(1); err != nil {
				return err
			}
			s := &g.segments[i]
			if s.remote == nil || s.hi.Before(start) || !s.lo.Before(end) {
				continue
			}
			if s.remote.search.Bytes != 0 {
				if err := indexed.open(ctx, g.dir, s, work); err != nil {
					return err
				}
				if err := indexed.index.scanEvents(ctx, &indexed.reader, start, end, filter, projector, work,
					func(raw checkpoint.BlockRow, event ingest.OCSFEvent) error { return visit(raw.Row.TS, event) }); err != nil {
					return err
				}
				continue
			}
			point, err := s.watchSeek(Position{Time: start}, work)
			if err != nil {
				return err
			}
			cur := s.block.Cursor(archiveReaderAt{s.remote, &cache}, point)
			for !cur.AtEnd() {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := work.Charge(1); err != nil {
					return err
				}
				row, err := cur.Next(&scratch)
				if err != nil {
					return segmentError(s.name, err)
				}
				if !row.Time.Before(end) {
					break
				}
				if row.Time.Before(start) {
					continue
				}
				raw, err := watchReadLine(&cur, row, &line, work)
				if err != nil {
					return err
				}
				event, ok, err := projector.ProjectWithWork(raw.Row.Line, work)
				if err != nil {
					return err
				}
				if ok && filter.Matches(event) {
					if err := visit(row.Time, event); err != nil {
						return err
					}
				}
			}
		}
		return ctx.Err()
	})
}
