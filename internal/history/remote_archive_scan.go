package history

import (
	"context"
	"os"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

func (a *archiveScanCursor) resumeRemote(head *scanHead, remote *archiveReadCache, work *store.QueryWork, scratch *checkpoint.BlockScratch) error {
	c := &a.cursor
	s := head.archive
	if c.source.seg == s && c.ready && c.position == head.archiveAt {
		return nil
	}
	if err := work.Charge(1); err != nil {
		return err
	}
	*c = cursor{source: segmentSource{seg: s, remote: remote, page: c.source.page[:0]}, position: head.archiveAt}
	c.decoder = s.block.Cursor(&c.source, c.position)
	row, err := c.decoder.Next(scratch)
	if err != nil {
		return segmentError(s.name, err)
	}
	c.key = Position{row.Time, row.Ordinal}
	if c.key != head.archiveKey {
		return corrupt(s.name, "archive scan position changed")
	}
	c.lineLen, c.ready = row.LineBytes, true
	return nil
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
	scratch checkpoint.BlockScratch
	last    *checkpoint.BlockCursor
	run     *archiveRun
	point   checkpoint.BlockPosition
	row     checkpoint.BlockRecord
	line    []byte
}

func (scan *remoteEventScan) eventRun(s *segment) ingest.EventRun {
	src := archiveReaderAt{s.remote, &scan.cache}
	var cur checkpoint.BlockCursor
	return ingest.EventRun{
		Count: int(s.archiveRows),
		SeekKey: func(_ uint64, at time.Time, work *store.QueryWork) (int, error) {
			point, err := s.watchSeek(Position{Time: at}, work)
			if err != nil {
				return 0, err
			}
			cur = s.block.Cursor(src, point)
			return 0, nil
		},
		ReadCandidate: func(_ int, key uint64, work *store.QueryWork) (ingest.Posting, error) {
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
			point := s.block.PositionAt(p.Offset, p.Aux)
			if scan.last == nil || scan.run != s.remote || scan.point != point {
				cur := s.block.Cursor(src, point)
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
		cache := archiveReadCache{ctx: ctx}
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
