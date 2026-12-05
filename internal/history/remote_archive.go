package history

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

// ArchiveRangeSize bounds each remote read. The placement records an
// independent SHA-256 for each aligned range, including the short final range.
const ArchiveRangeSize = 256 << 10

// ArchiveStore transfers immutable encoded runs by their full content digest.
// Put must be conditional. It may return an error after the object has been
// created. ReadRange must require partial content for the exact interval and
// total size. History owns verification of the returned bytes.
type ArchiveStore interface {
	Identity() [sha256.Size]byte
	Put(ctx context.Context, digest [sha256.Size]byte, data []byte) error
	ReadRange(ctx context.Context, digest [sha256.Size]byte, size, offset int64, dst []byte) error
}

type archivePlacement struct {
	store ArchiveStore
	runs  map[string]*archiveRun
	rows  uint64
}

type archiveRun struct {
	store  ArchiveStore
	digest [sha256.Size]byte
	size   int64
	rows   uint32
	layout checkpoint.BlockLayout
	lo, hi time.Time
	line   uint32
	ranges [][sha256.Size]byte
	points []seekPoint
	search archiveDiskSearch
}

func (s *segment) encodedSize() int64 {
	if s.remote != nil {
		return s.remote.size
	}
	return s.stat.Size()
}

func (run *archiveRun) install(s *segment, meta checkpoint.Segment) error {
	if s.digest != run.digest || s.archiveRows != run.rows || meta.Size != run.size || run.rows == 0 {
		return corrupt(s.name, "archive placement differs from manifest")
	}
	block, err := run.layout.Restore(meta, checkpoint.BlockInfo{MinTime: run.lo, MaxTime: run.hi})
	if err != nil {
		return segmentError(s.name, err)
	}
	for _, p := range run.points {
		off, skip := p.position.Coordinates()
		if !block.CanLocate(off, skip) || p.key.Time.Before(run.lo) || p.key.Time.After(run.hi) ||
			p.key.Ordinal < s.archiveFirst || p.key.Ordinal-s.archiveFirst >= uint64(run.rows) {
			return corrupt(s.name, "invalid archive seek point")
		}
	}
	if run.points[0].position != block.Start() || !run.points[0].key.Time.Equal(run.lo) {
		return corrupt(s.name, "invalid archive start")
	}
	s.remote, s.block, s.lo, s.hi = run, block, run.lo, run.hi
	s.first, s.last = s.archiveFirst, s.archiveFirst+uint64(run.rows)-1
	s.dense, s.points, s.maxLineBytes = true, run.points, int(run.line)
	return nil
}

func makeArchiveRun(archive ArchiveStore, s *segment, b []byte) *archiveRun {
	run := &archiveRun{store: archive, digest: s.digest, size: int64(len(b)), rows: s.archiveRows, layout: s.block.Layout(),
		lo: s.lo, hi: s.hi, line: uint32(s.maxLineBytes)}
	for start := 0; start < len(b); start += ArchiveRangeSize {
		run.ranges = append(run.ranges, sha256.Sum256(b[start:min(start+ArchiveRangeSize, len(b))]))
	}
	stride := max(1, (len(s.points)+archiveSeekPoints-1)/archiveSeekPoints)
	for i := 0; i < len(s.points); i += stride {
		run.points = append(run.points, s.points[i])
	}
	return run
}

func (run *archiveRun) fetch(ctx context.Context, dst []byte, at int64) error {
	if err := run.store.ReadRange(ctx, run.digest, run.size, at, dst); err != nil {
		return fmt.Errorf("%w: read object %x at %d: %w", store.ErrArchiveUnavailable, run.digest, at, err)
	}
	if sha256.Sum256(dst) != run.ranges[at/ArchiveRangeSize] {
		return fmt.Errorf("%w: object %x range digest at %d", store.ErrArchiveUnavailable, run.digest, at)
	}
	return nil
}

// archiveReadCache is owned by one scan. It keeps one verified range even
// when a read spans an aligned boundary or the scan rotates among runs.
type archiveReadCache struct {
	ctx  context.Context
	work *store.QueryWork
	run  *archiveRun
	at   int64
	data []byte
}

func (c *archiveReadCache) read(run *archiveRun, b []byte, off int64) (int, error) {
	if off < 0 || off > run.size || int64(len(b)) > run.size-off {
		return 0, io.ErrUnexpectedEOF
	}
	var n int
	for len(b) > 0 {
		at := off / ArchiveRangeSize * ArchiveRangeSize
		if c.run != run || c.at != at {
			c.run = nil
			size := int(min(int64(ArchiveRangeSize), run.size-at))
			if err := c.work.Charge(1, (uint64(size)+15)/16); err != nil {
				return n, err
			}
			if cap(c.data) < size {
				c.data = make([]byte, size)
			}
			c.data = c.data[:size]
			if err := run.fetch(c.ctx, c.data, at); err != nil {
				return n, err
			}
			c.run, c.at = run, at
		}
		copied := copy(b, c.data[off-at:])
		n += copied
		off += int64(copied)
		b = b[copied:]
	}
	return n, nil
}

type archiveReaderAt struct {
	run   *archiveRun
	cache *archiveReadCache
}

func (r archiveReaderAt) ReadAt(b []byte, off int64) (int, error) {
	return r.cache.read(r.run, b, off)
}

// OpenArchivedSegment supplies the exact encoded block to export consumers
// from this capture's placement. The caller retains the capture until Close.
func (r *Reader) OpenArchivedSegment(ctx context.Context, name string) (out io.ReadCloser, err error) {
	err = r.withScanGeneration(func(g *generation) error {
		for i := range g.segments {
			s := &g.segments[i]
			if s.name == name && s.remote != nil {
				src := archiveReaderAt{s.remote, &archiveReadCache{ctx: ctx}}
				out = io.NopCloser(io.NewSectionReader(src, 0, s.remote.size))
				break
			}
		}
		return ctx.Err()
	})
	return out, err
}

// RemoteOverlap uses only the bounds captured from verified local blocks.
func (r *Reader) RemoteOverlap(start, end time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gen == nil || r.gen.remoteRows == 0 {
		return false
	}
	for i := range r.gen.segments {
		s := &r.gen.segments[i]
		if s.remote != nil && !s.hi.Before(start) && s.lo.Before(end) {
			return true
		}
	}
	return false
}

const (
	archivePlacementName  = "bog.archive-placement"
	archivePlacementStage = ".bog.archive-placement-stage"
	archivePlacementV1    = "BOGARP01"
	archivePlacementMagic = "BOGARP02"
	archiveSeekPoints     = 8
	archivePlacementLimit = 64 << 20
)

// Fixed-width little-endian placement fields, followed by range digests and
// sparse seek points. The manifest supplies the ordinal extent of each run.
type archiveDiskRun struct {
	Name       [segmentNameSize]byte
	Digest     [sha256.Size]byte
	Size, Rows uint32
	Layout     checkpoint.BlockLayout
	Lo, Hi     archiveDiskTime
	Line       uint32
	Points     uint32
}

type archiveDiskTime struct {
	Seconds int64
	Nanos   uint32
}

func diskTime(t time.Time) archiveDiskTime {
	return archiveDiskTime{t.Unix(), uint32(t.Nanosecond())}
}

func (t archiveDiskTime) time() time.Time { return time.Unix(t.Seconds, int64(t.Nanos)).UTC() }

type archiveDiskSeek struct {
	Time         archiveDiskTime
	Ordinal      uint64
	Offset, Skip uint32
}

type archiveDiskSearch struct {
	Bytes, PlainBytes uint32
	Digest            [sha256.Size]byte
}

func readArchivePlacement(dir *os.File, store ArchiveStore) (_ *archivePlacement, err error) {
	p := &archivePlacement{store: store, runs: make(map[string]*archiveRun)}
	f, info, err := openRegular(dir, archivePlacementName)
	if errors.Is(err, os.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if info.Size() > archivePlacementLimit {
		return nil, corrupt(archivePlacementName, "placement exceeds size limit")
	}
	b, err := io.ReadAll(io.LimitReader(f, archivePlacementLimit+1))
	if err != nil {
		return nil, err
	}
	const header = len(archivePlacementMagic) + sha256.Size + 4
	if len(b) < header+sha256.Size || len(b) > archivePlacementLimit {
		return nil, corrupt(archivePlacementName, "invalid placement envelope")
	}
	version := string(b[:len(archivePlacementMagic)])
	if version != archivePlacementMagic && version != archivePlacementV1 {
		return nil, corrupt(archivePlacementName, "unknown placement version")
	}
	payload := b[:len(b)-sha256.Size]
	if sha256.Sum256(payload) != [sha256.Size]byte(b[len(payload):]) {
		return nil, corrupt(archivePlacementName, "placement checksum")
	}
	if store == nil || store.Identity() != [sha256.Size]byte(b[len(archivePlacementMagic):header-4]) {
		return nil, errors.New("archive-url must match the database's durable archive placement")
	}
	count := binary.LittleEndian.Uint32(payload[header-4:])
	if count == 0 || count > checkpoint.MaxArchiveSegments {
		return nil, corrupt(archivePlacementName, "invalid placement count")
	}
	payload = payload[header:]
	for range count {
		var d archiveDiskRun
		n, err := binary.Decode(payload, binary.LittleEndian, &d)
		if err != nil {
			return nil, corrupt(archivePlacementName, "truncated placement run")
		}
		payload = payload[n:]
		name := string(d.Name[:])
		numRanges := (int(d.Size) + ArchiveRangeSize - 1) / ArchiveRangeSize
		if !validSegmentName(name) || p.runs[name] != nil || d.Size == 0 || d.Size > checkpoint.MaxBlockSize ||
			d.Rows == 0 || d.Line > checkpoint.MaxLineSize || d.Points == 0 || d.Points > archiveSeekPoints ||
			d.Lo.Nanos >= 1e9 || d.Hi.Nanos >= 1e9 || d.Hi.time().Before(d.Lo.time()) ||
			len(payload) < numRanges*sha256.Size {
			return nil, corrupt(name, "invalid archive placement")
		}
		run := &archiveRun{store: store, digest: d.Digest, size: int64(d.Size), rows: d.Rows, layout: d.Layout,
			lo: d.Lo.time(), hi: d.Hi.time(), line: d.Line, ranges: make([][sha256.Size]byte, numRanges)}
		for i := range run.ranges {
			run.ranges[i] = [sha256.Size]byte(payload[:sha256.Size])
			payload = payload[sha256.Size:]
		}
		var locator checkpoint.BlockReader
		for i := range d.Points {
			var seek archiveDiskSeek
			n, err := binary.Decode(payload, binary.LittleEndian, &seek)
			if err != nil || seek.Time.Nanos >= 1e9 {
				return nil, corrupt(name, "invalid archive seek")
			}
			payload = payload[n:]
			key := Position{Time: seek.Time.time(), Ordinal: seek.Ordinal}
			if i != 0 && !run.points[i-1].key.less(key) {
				return nil, corrupt(name, "unordered archive seek")
			}
			run.points = append(run.points, seekPoint{key, locator.PositionAt(seek.Offset, seek.Skip)})
		}
		if version == archivePlacementMagic {
			n, err := binary.Decode(payload, binary.LittleEndian, &run.search)
			if err != nil || !run.search.valid(run.size) {
				return nil, corrupt(name, "invalid search index placement")
			}
			payload = payload[n:]
		}
		p.runs[name] = run
		p.rows += uint64(run.rows)
	}
	if len(payload) != 0 {
		return nil, corrupt(archivePlacementName, "trailing placement data")
	}
	return p, nil
}

func writeArchivePlacement(dir *os.File, p *archivePlacement) (err error) {
	size := len(archivePlacementMagic) + sha256.Size + 4 + sha256.Size
	for _, run := range p.runs {
		size += binary.Size(archiveDiskRun{}) + len(run.ranges)*sha256.Size +
			len(run.points)*binary.Size(archiveDiskSeek{}) + binary.Size(archiveDiskSearch{})
	}
	if size > archivePlacementLimit {
		return checkpoint.ErrExhausted
	}
	fd, err := openat(int(dir.Fd()), archivePlacementStage, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), archivePlacementStage)
	renamed := false
	defer func() {
		if !renamed {
			err = errors.Join(err, unlinkat(int(dir.Fd()), archivePlacementStage))
		}
	}()
	h := sha256.New()
	w := io.MultiWriter(f, h)
	encode := func() error {
		identity := p.store.Identity()
		header := append([]byte(archivePlacementMagic), identity[:]...)
		if _, err := w.Write(binary.LittleEndian.AppendUint32(header, uint32(len(p.runs)))); err != nil {
			return err
		}
		for name, run := range p.runs {
			d := archiveDiskRun{Digest: run.digest, Size: uint32(run.size), Rows: run.rows, Layout: run.layout,
				Lo: diskTime(run.lo), Hi: diskTime(run.hi), Line: run.line, Points: uint32(len(run.points))}
			copy(d.Name[:], name)
			if err := binary.Write(w, binary.LittleEndian, d); err != nil {
				return err
			}
			for _, sum := range run.ranges {
				if _, err := w.Write(sum[:]); err != nil {
					return err
				}
			}
			for _, point := range run.points {
				off, skip := point.position.Coordinates()
				if err := binary.Write(w, binary.LittleEndian, archiveDiskSeek{diskTime(point.key.Time), point.key.Ordinal, off, skip}); err != nil {
					return err
				}
			}
			if err := binary.Write(w, binary.LittleEndian, run.search); err != nil {
				return err
			}
		}
		_, err := f.Write(h.Sum(nil))
		return err
	}
	if err := f.Chmod(0600); err != nil {
		return errors.Join(err, f.Close())
	}
	err = encode()
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := renameat(int(dir.Fd()), archivePlacementStage, archivePlacementName); err != nil {
		return err
	}
	renamed = true
	return dir.Sync()
}
