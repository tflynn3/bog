package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/ingest"
	"bog/internal/wal"
)

const (
	ordinaryManifest         = "bog.checkpoint"
	manifestLimit            = checkpoint.MaxManifestBytes
	checkpointBytes          = 16 << 20
	unorderedCheckpointBytes = 4 << 20
	checkpointFrames         = 4096
	maxRetired               = 8
)

type retained struct {
	wal                  *wal.Log
	root                 *os.Root
	dir                  *os.File
	publisher            *checkpoint.Publisher
	catalog              *history.Catalog
	budget               *checkpoint.Budget
	projector            *ingest.EventProjector
	rawLiterals          rawLiteralCache
	historical           bool
	policy               storagePolicy
	eventSpoolRoot       *os.Root
	eventSpoolDir        *os.File
	historicalEventCache *os.File

	// Opens after the WAL publishes its derived postings. Event search, append,
	// and compaction share this gate. Raw captures are available independently.
	eventIndexReady atomic.Bool
	archiveOffload  sync.Mutex
	maintenance     sync.Mutex // serializes checkpoint work and runtime mapping builds

	// mu pairs the installed catalog generation with the WAL selector and
	// protects view ownership and maintenance status.
	mu                 sync.Mutex
	current            history.Generation
	ordinaryWALRetired bool
	manifest           string
	views              map[string]*retainedView
	nextID             uint64
	retired            []retiredGeneration
	pending            compactionJob
	requested          uint64
	running            bool
	stopping           atomic.Bool
	failed             error
	ordinal            uint64 // Durable publication sequence.
	wake               chan struct{}
	done               chan struct{}
	fatal              chan error
	cancel             context.CancelFunc
	auto               bool
	bulkHeapLimit      int64

	progressMu sync.Mutex
	progress   chan struct{}

	// Maintenance owns this flag through drain. The selected view is known,
	// but the publisher still holds staging charges for unfinished cleanup.
	cleanupPending bool

	// Startup hands these to maintenance, then shutdown takes over after
	// maintenance drains. Reclamation needs the publication lock released
	// by a successful pin handoff.
	startupPin     bool
	startupRetired []string
}

type retiredGeneration struct {
	generation history.Generation
	manifest   string
	tail       wal.RetiredTail
	ordinary   bool
}

func retainedBudget(expanded bool) *checkpoint.Budget {
	limits := checkpoint.Limits{
		checkpoint.StagingBytes:      4 << 30,
		checkpoint.ReplayTailBytes:   wal.MaxTailBytes,
		checkpoint.PinnedGenerations: 4,
		checkpoint.LiveCaptures:      73, // 64 paginated captures + 8 concurrent queries + 1 maintenance reader.
	}
	if expanded {
		limits[checkpoint.PinnedGenerations]++ // One immutable historical generation.
		limits[checkpoint.LiveCaptures] *= 2   // One reader per member of a paired capture.
	}
	return checkpoint.NewBudget(limits)
}

func (s *retained) readManifest(name string) (_ []byte, _ [32]byte, err error) {
	f, err := s.wal.ReadArtifact(name)
	if err != nil {
		return nil, [32]byte{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	b, err := io.ReadAll(io.LimitReader(f, manifestLimit+1))
	if err != nil {
		return nil, [32]byte{}, err
	}
	_, id, err := checkpoint.DecodeManifest(b)
	return b, id, err
}

func rangeDigest(input io.ReaderAt, start, end int64) ([32]byte, error) {
	h := sha256.New()
	n, err := io.Copy(h, io.NewSectionReader(input, start, end-start))
	if err == nil && n != end-start {
		err = io.ErrUnexpectedEOF
	}
	return [32]byte(h.Sum(nil)), err
}

func checkpointPoint(a wal.Authority) (point checkpoint.RecoveryPoint, err error) {
	point.CoveredOffset, point.NextOrdinal = a.CoveredOffset, a.NextOrdinal
	point.CommittedEnd, point.CommittedOrdinal = a.CommittedEnd, a.CommittedOrdinal
	_, genErr := hex.Decode(point.Generation[:], []byte(a.Generation))
	_, sumErr := hex.Decode(point.SuffixSHA256[:], []byte(a.SuffixSHA256))
	return point, errors.Join(genErr, sumErr)
}

type recoveryView struct {
	s     *retained
	input io.ReaderAt
	point checkpoint.RecoveryPoint
	name  string

	segmentsOnce sync.Once
	segments     map[string]bool
	segmentsErr  error
}

func (v *recoveryView) Point() checkpoint.RecoveryPoint { return v.point }
func (v *recoveryView) OpenManifest() (io.ReadCloser, error) {
	f, err := v.s.wal.ReadArtifact(v.name)
	if err != nil {
		return nil, err
	}
	return f, nil
}
func (v *recoveryView) OpenSegment(name string) (io.ReadCloser, error) {
	v.segmentsOnce.Do(func() {
		raw, id, err := v.s.readManifest(v.name)
		if err != nil || id != v.point.Generation {
			v.segmentsErr = errors.Join(errors.New("captured manifest changed"), err)
			return
		}
		m, _, err := checkpoint.DecodeManifest(raw)
		if err != nil {
			v.segmentsErr = err
			return
		}
		v.segments = make(map[string]bool, len(m.Segments))
		for _, segment := range m.Segments {
			v.segments[segment.Name] = true
		}
	})
	if v.segmentsErr != nil {
		return nil, v.segmentsErr
	}
	if !v.segments[name] {
		return nil, fmt.Errorf("segment %q is outside the captured manifest", name)
	}
	f, err := v.s.wal.ReadArtifact(name)
	if err != nil {
		return nil, err
	}
	return f, nil
}
func (v *recoveryView) OpenSuffix() (io.ReadCloser, error) {
	p := v.point
	return io.NopCloser(io.NewSectionReader(v.input, p.CoveredOffset, p.CommittedEnd-p.CoveredOffset)), nil
}
