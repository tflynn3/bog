package history

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
)

const (
	manifestName  = "bog.checkpoint"
	manifestMax   = 256 << 10
	segmentPrefix = "bog-segment-"
	maxSeekPoints = 128
)

type manifest = checkpoint.Manifest

type seekPoint struct {
	key      Position
	position checkpoint.BlockPosition
}

type segment struct {
	name            string
	digest          [sha256.Size]byte
	stat            os.FileInfo
	remote          *archiveRun
	rawIndex        os.FileInfo
	lo, hi          time.Time // Inclusive verified timestamp bounds.
	points          []seekPoint
	search          []searchRange
	block           checkpoint.BlockReader
	events          segmentEvents
	archivePostings *archivePostingData
	requests        segmentRequests

	// Verified ordinal bounds also prune disjoint Watch delta scans.
	first, last  uint64 // Inclusive ordinal bounds.
	watch        []watchOrdinalRange
	maxLineBytes int
	dense        bool
	archiveFirst uint64
	archiveRows  uint32
	cold         bool
}

func parseDigest(s string) ([sha256.Size]byte, bool) {
	var sum [sha256.Size]byte
	if len(s) != hex.EncodedLen(len(sum)) || strings.Trim(s, "0123456789abcdef") != "" {
		return sum, false
	}
	_, err := hex.Decode(sum[:], []byte(s))
	return sum, err == nil
}

func readManifest(dir *os.File, name string) (_ manifest, _ GenerationID, err error) {
	f, info, err := openRegular(dir, name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return manifest{}, GenerationID{}, err
		}
		return manifest{}, GenerationID{}, fmt.Errorf("%w: manifest open: %w", ErrIntegrity, err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if info.Size() <= 0 || info.Size() > checkpoint.MaxManifestBytes {
		return manifest{}, GenerationID{}, fmt.Errorf("%w: invalid manifest size", ErrIntegrity)
	}
	b, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	if err != nil {
		return manifest{}, GenerationID{}, err
	}
	if int64(len(b)) != info.Size() {
		return manifest{}, GenerationID{}, fmt.Errorf("%w: manifest size changed", ErrIntegrity)
	}
	m, id, err := checkpoint.DecodeManifest(b)
	if err != nil {
		return manifest{}, GenerationID{}, errors.Join(ErrIntegrity, err)
	}
	if name != manifestName && name != checkpoint.GenerationManifestName(id) {
		return manifest{}, GenerationID{}, fmt.Errorf("%w: selected manifest identity changed", ErrIntegrity)
	}
	return *m, id, nil
}

func openRegular(dir *os.File, name string) (*os.File, os.FileInfo, error) {
	// All names are either constant or checked against the v1 basename format.
	fd, err := openat(int(dir.Fd()), name, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err == nil {
		st, ok := info.Sys().(*syscall.Stat_t)
		if !info.Mode().IsRegular() || !ok || st.Nlink != 1 || st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
			err = fmt.Errorf("%w: unsafe file %s", ErrIntegrity, name)
		}
	}
	if err != nil {
		return nil, nil, errors.Join(err, f.Close())
	}
	return f, info, nil
}

func openDirectory(path string) (*os.File, os.FileInfo, error) {
	dir, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, nil, err
	}
	return checkDirectory(dir)
}

// Reopen relative to the authority descriptor so the catalog owns an
// independent directory handle without consulting the configured path.
func openPinnedDirectory(dir *os.File) (*os.File, os.FileInfo, error) {
	if dir == nil {
		return nil, nil, errors.New("missing pinned history directory")
	}
	fd, err := openat(int(dir.Fd()), ".", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	return checkDirectory(os.NewFile(uintptr(fd), dir.Name()))
}

func checkDirectory(dir *os.File) (*os.File, os.FileInfo, error) {
	info, err := dir.Stat()
	if err != nil {
		return nil, nil, errors.Join(err, dir.Close())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return nil, nil, errors.Join(fmt.Errorf("%w: unsafe checkpoint directory", ErrIntegrity), dir.Close())
	}
	return dir, info, nil
}

// loadAt requires the publication lock and does not take ownership of dir.
func loadAt(ctx context.Context, dir *os.File) (*generation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkpoint.CheckPublication(dir); err != nil {
		return nil, err
	}
	g, _, err := loadAuthority(ctx, dir, manifestName)
	return g, err
}

// ValidatePinnedAuthority validates the manifest and every referenced segment.
// The caller must hold the publication lock, keep dir open, and independently
// validate the WAL boundary. Recovery can call this with staging present.
func ValidatePinnedAuthority(ctx context.Context, dir *os.File) (*checkpoint.Manifest, error) {
	if dir == nil {
		return nil, errors.New("missing pinned history directory")
	}
	_, m, err := loadAuthority(ctx, dir, manifestName)
	return m, err
}

func loadAuthority(ctx context.Context, dir *os.File, name string) (*generation, *checkpoint.Manifest, error) {
	if _, err := readArchivePlacement(dir, nil); err != nil {
		return nil, nil, err
	}
	return loadGeneration(ctx, dir, name, validationOptions{})
}

type validationOptions struct {
	archive        *archivePlacement
	budget         *checkpoint.Budget
	eventDir       *os.File
	eventCache     func() (*os.File, error)
	search         bool
	events         bool
	archiveIndexes bool
	indexFallback  bool
	projector      *ingest.EventProjector
}

func loadGeneration(ctx context.Context, dir *os.File, name string, options validationOptions) (*generation, *checkpoint.Manifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	m, id, err := readManifest(dir, name)
	if err != nil {
		return nil, nil, err
	}
	g, err := validateGeneration(ctx, dir, m, id, options)
	if err != nil {
		return nil, nil, err
	}
	return g, &m, nil
}

func validateGeneration(ctx context.Context, dir *os.File, m manifest, id GenerationID, options validationOptions) (*generation, error) {
	source, ok := parseDigest(m.SourceSHA256)
	if m.Version == 1 && !ok {
		return nil, fmt.Errorf("%w: invalid WAL prefix checksum", ErrIntegrity)
	}
	g := &generation{
		dir: dir, drained: make(chan struct{}), segments: make([]segment, len(m.Segments)),
		projector: options.projector, stagingBudget: options.budget,
	}
	g.info = Generation{
		ID: id, Boundary: Boundary{SourceSHA256: source, CoveredOffset: m.CoveredOffset, NextOrdinal: m.NextOrdinal},
		Drained: g.drained,
	}
	if m.Version == 3 {
		g.info.ArchiveCount = uint64(len(m.Segments) - m.LegacySegments)
		g.info.OldestArchiveID = m.Segments[m.LegacySegments].Name
	}
	var maxSize int
	base := m.LegacyRows
	for i, s := range m.Segments {
		sum, ok := parseDigest(s.SHA256)
		if !ok {
			return nil, fmt.Errorf("%w: invalid segment checksum for entry %d", ErrIntegrity, i)
		}
		g.segments[i] = segment{name: s.Name, digest: sum, archiveFirst: base, archiveRows: s.ArchiveRows, cold: s.ArchiveRows != 0 && i-m.LegacySegments >= residentArchiveBlocks}
		base += uint64(s.ArchiveRows)
		if options.archive != nil {
			if run := options.archive.runs[s.Name]; run != nil {
				if err := run.install(&g.segments[i], s); err != nil {
					return nil, err
				}
				g.remoteRows += uint64(run.rows)
				continue
			}
		}
		maxSize = max(maxSize, int(s.Size))
	}
	data := make([]byte, maxSize)
	if err := g.validate(ctx, m, data, options); err != nil {
		g.releaseRequestIndexes()
		return nil, err
	}
	var packed bool
	for i := range g.segments {
		segment := &g.segments[i]
		if segment.events.count != 0 {
			g.info.EventSegments++
		}
		g.info.MaxLineBytes = max(g.info.MaxLineBytes, segment.maxLineBytes)
		g.info.DictionaryRows += uint64(segment.block.Info.DictionaryRows)
		g.info.PackedRows += uint64(segment.block.Info.PackedRows)
		g.info.DecodedBytes += uint64(segment.block.Info.DecodedSize)
		g.info.StoredBytes += uint64(segment.encodedSize())
		g.info.RestartBytes += segment.block.RestartBytes()
		packed = packed || segment.block.Info.PackedRows != 0
	}
	if packed {
		g.info.RestartBytes += checkpoint.PackedScratchBytes
	}
	return g, nil
}

const segmentNameSize = len(segmentPrefix) + 32

func validSegmentName(name string) bool {
	return len(name) == segmentNameSize && strings.HasPrefix(name, segmentPrefix) &&
		strings.Trim(name[len(segmentPrefix):], "0123456789abcdef") == ""
}

func readExactAt(f *os.File, b []byte, off int64) error {
	// A negative projection page locator identifies a derived posting page
	// held by the pinned archive. Disk offsets are always nonnegative.
	if off < 0 {
		return readArchivePosting(f, b, off)
	}
	n, err := f.ReadAt(b, off)
	if err == nil && n != len(b) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (s *segment) readVerified(dir *os.File, b []byte) (err error) {
	f, info, err := openRegular(dir, s.name)
	if err != nil {
		return segmentError(s.name, err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if info.Size() != int64(len(b)) || (s.stat != nil && !sameSegment(s.stat, info)) {
		return corrupt(s.name, "segment file changed")
	}
	if err := readExactAt(f, b, 0); err != nil {
		return segmentError(s.name, err)
	}
	if sha256.Sum256(b) != s.digest {
		return corrupt(s.name, "segment checksum")
	}
	s.stat = info
	return nil
}

func sameSegment(a, b os.FileInfo) bool {
	// Both stats come from openRegular, which checks their concrete type.
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) &&
		changeTime(a.Sys().(*syscall.Stat_t)) == changeTime(b.Sys().(*syscall.Stat_t)) &&
		os.SameFile(a, b)
}

func corrupt(name, reason string) error {
	return fmt.Errorf("%w: %s: %s", ErrIntegrity, name, reason)
}

func segmentError(name string, err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return corrupt(name, "referenced segment is missing")
	}
	return fmt.Errorf("%w: %s: %w", ErrIntegrity, name, err)
}
