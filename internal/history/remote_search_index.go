package history

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"
)

const (
	remoteSearchMagic      = "BOGRSI01"
	remoteSearchRangeBytes = 16 << 10
	remoteSearchGroupBytes = 64 << 10
	remoteSearchMaxGroups  = 1 + checkpoint.MaxBlockSize/remoteSearchGroupBytes
)

// A sealed run can publish this index alongside its local placement. The
// placement authenticates the entire index and supplies the block layout.
// Opening the index needs no object-store access. Keep at most one run's
// index and one verified object range in the serial scan workspace.
type remoteSearchIndex struct {
	header remoteSearchHeader
	block  checkpoint.BlockReader
	groups []remoteSearchGroup
	ranges [][sha256.Size]byte
}

type remoteSearchHeader struct {
	Magic   [len(remoteSearchMagic)]byte
	Source  [sha256.Size]byte
	Mapping [sha256.Size]byte // Zero indicates an index built in raw-only mode.
	Size    uint32
	Groups  uint32
}

type remoteSearchTime struct {
	Seconds int64
	Nanos   uint32
}

func remoteSearchStamp(t time.Time) remoteSearchTime {
	return remoteSearchTime{t.Unix(), uint32(t.Nanosecond())}
}

func (s remoteSearchTime) time() time.Time {
	return time.Unix(s.Seconds, int64(s.Nanos)).UTC()
}

type remoteSearchGroup struct {
	First, Last  remoteSearchTime
	Offset, Skip uint32
	Rows         uint32
	Raw          [1024]byte
	Events       [512]byte
}

// buildRemoteSearchIndex derives all negative pruning decisions from a walk
// of the exact encoded bytes being archived. The caller verifies the upload
// and commits the index digest in the same publication as the placement.
func buildRemoteSearchIndex(ctx context.Context, block []byte, source [sha256.Size]byte,
	projector *ingest.EventProjector, events bool,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(block) > checkpoint.MaxBlockSize || sha256.Sum256(block) != source {
		return nil, corrupt(remoteSearchMagic, "source digest mismatch")
	}
	reader, err := checkpoint.OpenBlock(block)
	if err != nil {
		return nil, segmentError(remoteSearchMagic, err)
	}
	h := remoteSearchHeader{Source: source, Size: uint32(len(block))}
	copy(h.Magic[:], remoteSearchMagic)
	if events {
		h.Mapping = projector.MappingIdentity()
	}
	var groups []remoteSearchGroup
	var scratch checkpoint.BlockScratch
	var projection ingest.ProjectionBatch
	var decoded int
	var previous Position
	err = reader.Walk(ctx, block, &scratch, func(at checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) error {
		key := Position{row.Time, row.Ordinal}
		if len(groups) > 0 && !previous.less(key) {
			return corrupt(remoteSearchMagic, "unordered source rows")
		}
		previous = key
		if len(groups) == 0 || decoded >= remoteSearchGroupBytes {
			offset, skip := at.Coordinates()
			groups = append(groups, remoteSearchGroup{First: remoteSearchStamp(row.Time), Offset: offset, Skip: skip})
			decoded = 0
		}
		group := &groups[len(groups)-1]
		group.Last = remoteSearchStamp(row.Time)
		group.Rows++
		decoded += len(line) + 1
		addArchiveGrams(group.Raw[:], line)
		if events {
			if event, ok := projection.Project(projector, string(line)); ok {
				group.addEvent(event)
			}
		}
		return nil
	})
	if err != nil {
		return nil, segmentError(remoteSearchMagic, err)
	}
	h.Groups = uint32(len(groups))
	data, err := binary.Append(nil, binary.LittleEndian, h)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(block); start += remoteSearchRangeBytes {
		sum := sha256.Sum256(block[start:min(start+remoteSearchRangeBytes, len(block))])
		data = append(data, sum[:]...)
	}
	return binary.Append(data, binary.LittleEndian, groups)
}

// openRemoteSearchIndex checks the local metadata against the identity and
// layout of the pinned run. A matching source digest alone cannot authenticate
// a pruning table. want must come from the verified placement record.
func openRemoteSearchIndex(data []byte, want, source [sha256.Size]byte, size int64,
	block *checkpoint.BlockReader,
) (*remoteSearchIndex, error) {
	const name = remoteSearchMagic
	if size <= 0 || size > checkpoint.MaxBlockSize {
		return nil, corrupt(name, "invalid source size")
	}
	headerBytes := binary.Size(remoteSearchHeader{})
	groupBytes := binary.Size(remoteSearchGroup{})
	nranges := (size + remoteSearchRangeBytes - 1) / remoteSearchRangeBytes
	if len(data) < headerBytes ||
		len(data) > headerBytes+int(nranges)*sha256.Size+remoteSearchMaxGroups*groupBytes {
		return nil, corrupt(name, "invalid index size")
	}
	if sha256.Sum256(data) != want {
		return nil, corrupt(name, "index digest mismatch")
	}
	var h remoteSearchHeader
	if _, err := binary.Decode(data, binary.LittleEndian, &h); err != nil {
		return nil, segmentError(name, err)
	}
	if string(h.Magic[:]) != name || h.Source != source || int64(h.Size) != size ||
		h.Groups == 0 || h.Groups > remoteSearchMaxGroups ||
		len(data) != headerBytes+int(nranges)*sha256.Size+int(h.Groups)*groupBytes {
		return nil, corrupt(name, "index differs from placement")
	}
	index := &remoteSearchIndex{
		header: h, block: *block,
		ranges: make([][sha256.Size]byte, nranges), groups: make([]remoteSearchGroup, h.Groups),
	}
	data = data[headerBytes:]
	for i := range index.ranges {
		copy(index.ranges[i][:], data[:sha256.Size])
		data = data[sha256.Size:]
	}
	if _, err := binary.Decode(data, binary.LittleEndian, index.groups); err != nil {
		return nil, segmentError(name, err)
	}
	var rows int
	firstOffset, firstSkip := block.Start().Coordinates()
	for i := range index.groups {
		g := &index.groups[i]
		if g.Rows == 0 || int(g.Rows) > block.Info.Rows-rows ||
			!block.CanLocate(g.Offset, g.Skip) || g.First.Nanos >= 1e9 || g.Last.Nanos >= 1e9 ||
			g.Last.time().Before(g.First.time()) {
			return nil, corrupt(name, "invalid search group")
		}
		if i == 0 {
			if g.Offset != firstOffset || g.Skip != firstSkip || !g.First.time().Equal(block.Info.MinTime) {
				return nil, corrupt(name, "invalid first search group")
			}
		} else {
			prev := &index.groups[i-1]
			if g.Offset < prev.Offset || g.Offset == prev.Offset && g.Skip <= prev.Skip ||
				g.First.time().Before(prev.Last.time()) {
				return nil, corrupt(name, "unordered search groups")
			}
		}
		rows += int(g.Rows)
	}
	if rows != block.Info.Rows || !index.groups[len(index.groups)-1].Last.time().Equal(block.Info.MaxTime) {
		return nil, corrupt(name, "incomplete search group coverage")
	}
	return index, nil
}

// remoteSearchReadRange matches the archive transport's range read. The
// transport checks the response interval and fills dst with its entire body.
type remoteSearchReadRange func(ctx context.Context, source [sha256.Size]byte, size, offset int64, dst []byte) error

type remoteSearchReader struct {
	ctx   context.Context
	index *remoteSearchIndex
	read  remoteSearchReadRange
	work  *store.QueryWork
	part  int64
	data  []byte
}

func (r *remoteSearchReader) ReadAt(dst []byte, off int64) (int, error) {
	size := int64(r.index.header.Size)
	if off < 0 || off > size || int64(len(dst)) > size-off {
		return 0, io.ErrUnexpectedEOF
	}
	var n int
	for len(dst) > 0 {
		if err := r.ctx.Err(); err != nil {
			return n, err
		}
		part := off / remoteSearchRangeBytes
		if r.data == nil || r.part != part {
			at := part * remoteSearchRangeBytes
			length := int(min(remoteSearchRangeBytes, size-at))
			if err := r.work.Charge(1, (uint64(length)+15)/16); err != nil {
				return n, err
			}
			data := slices.Grow(r.data[:0], length)[:length]
			r.data = nil
			if err := r.read(r.ctx, r.index.header.Source, size, at, data); err != nil {
				return n, fmt.Errorf("archive search range at %d: %w", at, err)
			}
			if sha256.Sum256(data) != r.index.ranges[part] {
				return n, corrupt(remoteSearchMagic, fmt.Sprintf("object range digest mismatch at %d", at))
			}
			r.part, r.data = part, data
		}
		copied := copy(dst, r.data[off%remoteSearchRangeBytes:])
		dst, n, off = dst[copied:], n+copied, off+int64(copied)
	}
	return n, nil
}

// scanRaw visits exact matches within one pinned run in (time, ordinal)
// order. A successful negative decision needs no remote body. Callers stage
// results until the complete scan succeeds.
func (index *remoteSearchIndex) scanRaw(ctx context.Context, read remoteSearchReadRange,
	q Query, work *store.QueryWork, visit func(checkpoint.BlockRow) error,
) error {
	lower := Position{Time: q.Start}
	strict := q.After != nil && !q.After.less(lower)
	if strict {
		lower = *q.After
	}
	grams, count := archiveGrams(q.Contains)
	return index.scan(ctx, read, lower.Time, q.End, work, func(g *remoteSearchGroup) (bool, error) {
		if err := work.Charge(uint64(count)); err != nil {
			return false, err
		}
		for _, gram := range grams[:count] {
			if !remoteSearchHasBit(g.Raw[:], gram) {
				return false, nil
			}
		}
		return true, nil
	}, func(key Position) bool { return !strict || lower.less(key) },
		func(row checkpoint.BlockRow) error {
			if strings.Contains(row.Row.Line, q.Contains) {
				return visit(row)
			}
			return nil
		})
}

// scanEvents evaluates the complete typed filter on verified originals.
// A different projector or a raw-only index disables event pruning. This
// also allows a restart with a new mapping to find newly mapped originals.
func (index *remoteSearchIndex) scanEvents(ctx context.Context, read remoteSearchReadRange,
	start, end time.Time, filter ingest.OCSFFilter, projector *ingest.EventProjector, work *store.QueryWork,
	visit func(checkpoint.BlockRow, ingest.OCSFEvent) error,
) error {
	matchesMapping := index.header.Mapping == projector.MappingIdentity()
	var probes remoteEventProbes
	if matchesMapping {
		if err := work.Charge(uint64(len(filter.User)), uint64(len(filter.Path)), uint64(len(filter.SourceIP)),
			uint64(len(filter.ActorUID)), uint64(len(filter.UserUID)), uint64(len(filter.CommandLine))); err != nil {
			return err
		}
		probes = remoteEventKeys(filter)
	}
	return index.scan(ctx, read, start, end, work, func(g *remoteSearchGroup) (bool, error) {
		if !matchesMapping {
			return true, nil
		}
		if err := work.Charge(uint64(probes.count)); err != nil {
			return false, err
		}
		for _, key := range probes.keys[:probes.count] {
			if !remoteSearchHasBit(g.Events[:], key) {
				return false, nil
			}
		}
		return true, nil
	}, nil, func(row checkpoint.BlockRow) error {
		event, ok, err := projector.ProjectWithWork(row.Row.Line, work)
		if err != nil {
			return err
		}
		if ok && filter.Matches(event) {
			return visit(row, event)
		}
		return nil
	})
}

func (index *remoteSearchIndex) scan(ctx context.Context, read remoteSearchReadRange,
	start, end time.Time, work *store.QueryWork, possible func(*remoteSearchGroup) (bool, error),
	eligible func(Position) bool, visit func(checkpoint.BlockRow) error,
) error {
	if !start.Before(end) {
		return ctx.Err()
	}
	source := remoteSearchReader{ctx: ctx, index: index, read: read, work: work}
	scratch := checkpoint.NewIndexedBlockScratch(work)
	var line []byte
	var cursor checkpoint.BlockCursor
	for i := range index.groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		group := &index.groups[i]
		if err := work.Charge(1); err != nil {
			return err
		}
		if !group.First.time().Before(end) {
			break
		}
		if group.Last.time().Before(start) {
			continue
		}
		ok, err := possible(group)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		at := index.block.PositionAt(group.Offset, group.Skip)
		if cursor.Position() != at {
			cursor = index.block.Cursor(&source, at)
		}
		for range group.Rows {
			if err := work.Charge(1); err != nil {
				return err
			}
			row, err := cursor.Next(&scratch)
			if err != nil {
				return segmentError(remoteSearchMagic, err)
			}
			if !row.Time.Before(end) {
				return ctx.Err()
			}
			if row.Time.Before(start) || eligible != nil && !eligible(Position{row.Time, row.Ordinal}) {
				continue
			}
			raw, err := watchReadLine(&cursor, row, &line, work)
			if err != nil {
				return err
			}
			if err := visit(raw); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
