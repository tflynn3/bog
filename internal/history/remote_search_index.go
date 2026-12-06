package history

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
	"bog/internal/store"

	"github.com/klauspost/compress/zstd"
)

const (
	remoteSearchMagic      = "BOGRSI04"
	remoteSearchMagicV3    = "BOGRSI03"
	remoteSearchMagicV2    = "BOGRSI02"
	remoteSearchRangeBytes = 4 << 10
	remoteSearchGroupBytes = 64 << 10
	remoteSearchMaxGroups  = 1 + checkpoint.MaxBlockSize/remoteSearchGroupBytes
	remoteSearchSuffix     = ".remote-search-"
)

// A sealed run can publish this index alongside its local placement. The
// placement authenticates the entire index and supplies the block layout.
// Opening the index needs no object-store access. Keep at most one run's
// index and a bounded set of verified ranges in the serial scan workspace.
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
	Keys         [512]byte
}

type remoteSearchBuilder struct {
	projector *ingest.EventProjector
	events    bool
	scratch   checkpoint.BlockScratch
	groups    []remoteSearchGroup
	data      []byte
	encoded   []byte
	encoder   *zstd.Encoder
}

// build derives all negative pruning decisions from a walk
// of the exact encoded bytes being archived. The caller verifies the upload
// and commits the index digest in the same publication as the placement.
func (b *remoteSearchBuilder) build(ctx context.Context, block []byte, source [sha256.Size]byte) ([]byte, error) {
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
	if b.events {
		h.Mapping = b.projector.MappingIdentity()
	}
	groups := b.groups[:0]
	var projection ingest.ProjectionBatch
	var decoded int
	var previous Position
	err = reader.Walk(ctx, block, &b.scratch, func(at checkpoint.BlockPosition, row checkpoint.BlockRecord, line []byte) error {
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
		addRemoteRawWindows(group.Raw[:], line)
		if b.events {
			if event, ok := projection.Project(b.projector, string(line)); ok {
				group.addEvent(event)
			}
		}
		return nil
	})
	if err != nil {
		return nil, segmentError(remoteSearchMagic, err)
	}
	b.groups = groups
	h.Groups = uint32(len(groups))
	data, err := binary.Append(b.data[:0], binary.LittleEndian, h)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(block); start += remoteSearchRangeBytes {
		sum := sha256.Sum256(block[start:min(start+remoteSearchRangeBytes, len(block))])
		data = append(data, sum[:]...)
	}
	b.data, err = binary.Append(data, binary.LittleEndian, groups)
	return b.data, err
}

func (b *remoteSearchBuilder) pack(data []byte) ([]byte, error) {
	if b.encoder == nil {
		var err error
		b.encoder, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(remoteSearchWindow),
			zstd.WithLowerEncoderMem(true), zstd.WithEncoderCRC(false), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return nil, err
		}
	}
	b.encoded = b.encoder.EncodeAll(data, b.encoded[:0])
	if len(b.encoded) < len(data) {
		return b.encoded, nil
	}
	return data, nil
}

func (d archiveDiskSearch) valid(sourceSize int64) bool {
	if d.Bytes == 0 {
		return d == (archiveDiskSearch{})
	}
	return d.Digest != [sha256.Size]byte{} && d.Bytes <= d.PlainBytes &&
		d.PlainBytes >= uint32(binary.Size(remoteSearchHeader{})) && int(d.PlainBytes) <= remoteSearchMaxBytes(sourceSize)
}

func (d archiveDiskSearch) name(segment string) string {
	return segment + remoteSearchSuffix + hex.EncodeToString(d.Digest[:])
}

func (d archiveDiskSearch) publish(ctx context.Context, dir *os.File, segment string, budget *checkpoint.Budget, data []byte) error {
	name := d.name(segment)
	return publishIndex(ctx, dir, name, name+".tmp", budget, func(w io.Writer) error {
		return writeProjectionBytes(w, data)
	})
}

// Only the owner calls this at startup, after resolving the durable
// placement. A crash during upload can leave an unselected index behind.
func pruneRemoteSearchIndexes(dir *os.File, p *archivePlacement) (err error) {
	scan, _, err := openPinnedDirectory(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, scan.Close()) }()
	for {
		entries, readErr := scan.ReadDir(64)
		for _, entry := range entries {
			name := entry.Name()
			base, suffix, ok := strings.Cut(name, remoteSearchSuffix)
			if !ok || !validSegmentName(base) {
				continue
			}
			suffix = strings.TrimSuffix(suffix, ".tmp")
			if len(suffix) != sha256.Size*2 {
				continue
			}
			if _, err := hex.DecodeString(suffix); err != nil {
				continue
			}
			if run := p.runs[base]; run != nil && run.search.Bytes != 0 && name == run.search.name(base) {
				continue
			}
			if _, err := removeEventArtifact(dir, name); err != nil {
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

func remoteSearchMaxBytes(size int64) int {
	return binary.Size(remoteSearchHeader{}) + int((size+remoteSearchRangeBytes-1)/remoteSearchRangeBytes)*sha256.Size +
		remoteSearchMaxGroups*binary.Size(remoteSearchGroup{})
}

const (
	remoteSearchCacheParts = 16
	// A packed block's dictionary prefix can span 64 KiB and its header.
	remoteSearchPrefixParts = 17
	remoteSearchWindow      = 256 << 10
)

func (run *archiveRun) searchScanBytes() uint64 {
	if run.search.Bytes == 0 {
		return 0
	}
	// Serialized metadata, decoded groups and their alignment, and the verified
	// prefix and data ranges. A request reuses these buffers between runs.
	return 4*uint64(run.search.PlainBytes) +
		(remoteSearchCacheParts+remoteSearchPrefixParts)*remoteSearchRangeBytes + remoteSearchWindow
}

type remoteSearchWorkspace struct {
	run    *archiveRun
	data   []byte
	plain  []byte
	index  remoteSearchIndex
	reader remoteSearchReader
}

func (w *remoteSearchWorkspace) open(ctx context.Context, dir *os.File, s *segment, work *store.QueryWork) error {
	run := s.remote
	if w.run == run {
		return nil
	}
	if err := work.Charge(1, (uint64(run.search.Bytes)+15)/16, (uint64(run.search.PlainBytes)+15)/16); err != nil {
		return err
	}
	w.run = nil
	size := int(run.search.Bytes) + sha256.Size
	w.data = slices.Grow(w.data[:0], size)[:size]
	name := run.search.name(s.name)
	err := func() (err error) {
		f, info, err := openRegular(dir, name)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, f.Close()) }()
		if info.Size() != int64(size) {
			return corrupt(name, "search index file size")
		}
		if err := readExactAt(f, w.data, 0); err != nil {
			return err
		}
		encoded := w.data[:run.search.Bytes]
		if [sha256.Size]byte(w.data[run.search.Bytes:]) != run.search.Digest || sha256.Sum256(encoded) != run.search.Digest {
			return corrupt(name, "search index checksum")
		}
		data, err := w.unpack(encoded, run.search.PlainBytes)
		if err != nil {
			return err
		}
		return w.index.decode(data, run.digest, run.size, &s.block)
	}()
	if err != nil {
		return fmt.Errorf("%w: %s: %w", store.ErrArchiveUnavailable, name, err)
	}
	if w.reader.index == nil {
		w.reader.reset(ctx, &w.index, run.store.ReadRange, work)
	}
	w.reader.run, w.reader.read, w.run = run, run.store.ReadRange, run
	return nil
}

var remoteSearchDecoders = make(chan *zstd.Decoder, 1)

func (w *remoteSearchWorkspace) unpack(encoded []byte, size uint32) ([]byte, error) {
	if len(encoded) == int(size) {
		return encoded, nil
	}
	var codec *zstd.Decoder
	select {
	case codec = <-remoteSearchDecoders:
	default:
		var err error
		codec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(remoteSearchWindow),
			zstd.WithDecoderMaxMemory(remoteSearchWindow), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return nil, err
		}
	}
	defer func() {
		select {
		case remoteSearchDecoders <- codec:
		default:
			codec.Close()
		}
	}()
	w.plain = slices.Grow(w.plain[:0], int(size))
	data, err := codec.DecodeAll(encoded, w.plain[:0:size])
	if err != nil || len(data) != int(size) {
		return nil, corrupt(remoteSearchMagic, "invalid search index frame")
	}
	return data, nil
}

// decode checks the authenticated metadata against the identity and layout
// of the pinned run.
func (index *remoteSearchIndex) decode(data []byte, source [sha256.Size]byte, size int64,
	block *checkpoint.BlockReader,
) error {
	const name = remoteSearchMagic
	if size <= 0 || size > checkpoint.MaxBlockSize {
		return corrupt(name, "invalid source size")
	}
	headerBytes := binary.Size(remoteSearchHeader{})
	groupBytes := binary.Size(remoteSearchGroup{})
	nranges := (size + remoteSearchRangeBytes - 1) / remoteSearchRangeBytes
	if len(data) < headerBytes ||
		len(data) > remoteSearchMaxBytes(size) {
		return corrupt(name, "invalid index size")
	}
	var h remoteSearchHeader
	if _, err := binary.Decode(data, binary.LittleEndian, &h); err != nil {
		return segmentError(name, err)
	}
	magic := string(h.Magic[:])
	if (magic != name && magic != remoteSearchMagicV3 && magic != remoteSearchMagicV2) || h.Source != source || int64(h.Size) != size ||
		h.Groups == 0 || h.Groups > remoteSearchMaxGroups ||
		len(data) != headerBytes+int(nranges)*sha256.Size+int(h.Groups)*groupBytes {
		return corrupt(name, "index differs from placement")
	}
	index.header, index.block = h, *block
	index.ranges = slices.Grow(index.ranges[:0], int(nranges))[:nranges]
	index.groups = slices.Grow(index.groups[:0], int(h.Groups))[:h.Groups]
	data = data[headerBytes:]
	for i := range index.ranges {
		copy(index.ranges[i][:], data[:sha256.Size])
		data = data[sha256.Size:]
	}
	if _, err := binary.Decode(data, binary.LittleEndian, index.groups); err != nil {
		return segmentError(name, err)
	}
	var rows int
	firstOffset, firstSkip := block.Start().Coordinates()
	for i := range index.groups {
		g := &index.groups[i]
		if g.Rows == 0 || int(g.Rows) > block.Info.Rows-rows ||
			!block.CanLocate(g.Offset, g.Skip) || g.First.Nanos >= 1e9 || g.Last.Nanos >= 1e9 ||
			g.Last.time().Before(g.First.time()) {
			return corrupt(name, "invalid search group")
		}
		if i == 0 {
			if g.Offset != firstOffset || g.Skip != firstSkip || !g.First.time().Equal(block.Info.MinTime) {
				return corrupt(name, "invalid first search group")
			}
		} else {
			prev := &index.groups[i-1]
			if g.Offset < prev.Offset || g.Offset == prev.Offset && g.Skip <= prev.Skip ||
				g.First.time().Before(prev.Last.time()) {
				return corrupt(name, "unordered search groups")
			}
		}
		rows += int(g.Rows)
	}
	if rows != block.Info.Rows || !index.groups[len(index.groups)-1].Last.time().Equal(block.Info.MaxTime) {
		return corrupt(name, "incomplete search group coverage")
	}
	return nil
}

// remoteSearchReadRange matches the archive transport's range read. The
// transport checks the response interval and fills dst with its entire body.
type remoteSearchReadRange func(ctx context.Context, source [sha256.Size]byte, size, offset int64, dst []byte) error

type remoteSearchReader struct {
	ctx    context.Context
	index  *remoteSearchIndex
	read   remoteSearchReadRange
	work   *store.QueryWork
	run    *archiveRun
	data   [remoteSearchCacheParts]remoteSearchPart
	prefix [remoteSearchPrefixParts]remoteSearchPart
}

type remoteSearchPart struct {
	run  *archiveRun
	part int64
	data []byte
}

func (r *remoteSearchReader) reset(ctx context.Context, index *remoteSearchIndex, read remoteSearchReadRange, work *store.QueryWork) {
	*r = remoteSearchReader{ctx: ctx, index: index, read: read, work: work}
}

func (r *remoteSearchReader) rangeSlot(part int64) *remoteSearchPart {
	if part*remoteSearchRangeBytes >= int64(r.index.block.Layout().Start) || part >= remoteSearchPrefixParts {
		// Offset alone would evict the same parts each time the query
		// switched between two runs.
		bucket := (uint64(part) + uint64(r.index.header.Source[0])) % remoteSearchCacheParts
		return &r.data[bucket]
	}
	// Keep verified dictionary parts in recency order, independently of
	// sequential data reads. Most packed runs need only a few of these.
	i := len(r.prefix) - 1
	for j := range r.prefix {
		entry := &r.prefix[j]
		if len(entry.data) != 0 && entry.run == r.run && entry.part == part {
			i = j
			break
		}
	}
	entry := r.prefix[i]
	copy(r.prefix[1:i+1], r.prefix[:i])
	r.prefix[0] = entry
	return &r.prefix[0]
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
		at := part * remoteSearchRangeBytes
		entry := r.rangeSlot(part)
		if len(entry.data) == 0 || entry.run != r.run || entry.part != part {
			length := int(min(remoteSearchRangeBytes, size-at))
			if err := r.work.Charge(1, (uint64(length)+15)/16); err != nil {
				return n, err
			}
			data := slices.Grow(entry.data[:0], length)[:length]
			entry.data = data[:0]
			if err := r.read(r.ctx, r.index.header.Source, size, at, data); err != nil {
				return n, fmt.Errorf("%w: object %x range at %d: %w", store.ErrArchiveUnavailable, r.index.header.Source, at, err)
			}
			if sha256.Sum256(data) != r.index.ranges[part] {
				return n, fmt.Errorf("%w: %w", store.ErrArchiveUnavailable,
					corrupt(remoteSearchMagic, fmt.Sprintf("object range digest mismatch at %d", at)))
			}
			entry.run, entry.part, entry.data = r.run, part, data
		}
		copied := copy(dst, entry.data[off%remoteSearchRangeBytes:])
		dst, n, off = dst[copied:], n+copied, off+int64(copied)
	}
	return n, nil
}

type remoteSearchPosition struct {
	next int
	rows uint32
}

func (p *remoteSearchPosition) selectGroup(ctx context.Context, index *remoteSearchIndex, start, end time.Time,
	work *store.QueryWork, possible func(*remoteSearchGroup) (bool, error),
) (checkpoint.BlockPosition, bool, error) {
	for p.next < len(index.groups) {
		if err := ctx.Err(); err != nil {
			return checkpoint.BlockPosition{}, false, err
		}
		if err := work.Charge(1); err != nil {
			return checkpoint.BlockPosition{}, false, err
		}
		group := &index.groups[p.next]
		p.next++
		if !group.First.time().Before(end) {
			break
		}
		if group.Last.time().Before(start) {
			continue
		}
		ok, err := possible(group)
		if err != nil {
			return checkpoint.BlockPosition{}, false, err
		}
		if ok {
			p.rows = group.Rows
			return index.block.PositionAt(group.Offset, group.Skip), true, nil
		}
	}
	return checkpoint.BlockPosition{}, false, nil
}

func remoteRawCandidate(group *remoteSearchGroup, grams []uint64, work *store.QueryWork) (bool, error) {
	if err := work.Charge(uint64(len(grams))); err != nil {
		return false, err
	}
	for _, gram := range grams {
		if !remoteSearchHasBit(group.Raw[:], gram) {
			return false, nil
		}
	}
	return true, nil
}

// Decimal IDs create many distinct windows even in repetitive logs. Fold
// their digits, preserving the spelling in windows where a digit follows a
// letter. Both decisions depend only on the bytes inside the window, so an
// exact infix always yields the same probes as its occurrence in a line.
type remoteRawHash struct {
	exact, folded uint64
	joined        uint16
}

var remoteRawDigits = func() [256]uint64 {
	var table [256]uint64
	for i := range table {
		table[i] = uint64(i)
		if i >= '0' && i <= '9' {
			table[i] = '0'
		}
	}
	return table
}()

func (h *remoteRawHash) shift(prev, c byte) {
	h.exact = h.exact*rawIndexFactor + uint64(c)
	h.folded = h.folded*rawIndexFactor + remoteRawDigits[c]
	h.joined = (h.joined << 1) & (1<<(rawIndexWindow-1) - 1)
	if letter := prev | 0x20; 'a' <= letter && letter <= 'z' && '0' <= c && c <= '9' {
		h.joined |= 1
	}
}

func (h remoteRawHash) key() uint64 {
	if h.joined != 0 {
		return h.exact
	}
	return h.folded
}

func remoteRawWindow[T string | []byte](text T) remoteRawHash {
	var hash remoteRawHash
	var prev byte
	for i := range rawIndexWindow {
		hash.shift(prev, text[i])
		prev = text[i]
	}
	return hash
}

func addRemoteRawWindows(dst, line []byte) {
	if len(line) < rawIndexWindow {
		return
	}
	hash := remoteRawWindow(line)
	for i := 0; ; i++ {
		bit := rawWindowBit(hash.key(), len(dst))
		dst[bit/8] |= 1 << (bit % 8)
		if i+rawIndexWindow == len(line) {
			break
		}
		hash.shift(line[i+rawIndexWindow-1], line[i+rawIndexWindow])
		hash.exact -= rawIndexOutgoing * uint64(line[i])
		hash.folded -= rawIndexOutgoing * remoteRawDigits[line[i]]
	}
}

func remoteRawWindows(literal string) (hashes [rawIndexMaxProbes]uint64, count int) {
	windows := len(literal) - rawIndexWindow + 1
	count = min(rawIndexMaxProbes, max(0, windows))
	for i := range count {
		start := i * (windows - 1) / max(1, count-1)
		hashes[i] = remoteRawWindow(literal[start:]).key()
	}
	return hashes, count
}

// scanEvents evaluates the complete typed filter on verified originals.
// A different projector or a raw-only index disables event pruning. This
// also allows a restart with a new mapping to find newly mapped originals.
func (index *remoteSearchIndex) scanEvents(ctx context.Context, source *remoteSearchReader,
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
		probes = makeRemoteEventProbes(filter)
	}
	return index.scan(ctx, source, start, end, work, func(g *remoteSearchGroup) (bool, error) {
		if !matchesMapping {
			return true, nil
		}
		return probes.mayMatch(g, string(index.header.Magic[:]), work)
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

func (index *remoteSearchIndex) scan(ctx context.Context, source *remoteSearchReader,
	start, end time.Time, work *store.QueryWork, possible func(*remoteSearchGroup) (bool, error),
	eligible func(Position) bool, visit func(checkpoint.BlockRow) error,
) error {
	if !start.Before(end) {
		return ctx.Err()
	}
	scratch := checkpoint.NewIndexedBlockScratch(work)
	var line []byte
	var cursor checkpoint.BlockCursor
	var pos remoteSearchPosition
	for {
		at, ok, err := pos.selectGroup(ctx, index, start, end, work, possible)
		if err != nil || !ok {
			return err
		}
		if cursor.Position() != at {
			cursor = index.block.Cursor(source, at)
		}
		for range pos.rows {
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
}
