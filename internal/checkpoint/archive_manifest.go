package checkpoint

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
)

const (
	archiveManifestMagic = "BOGARC03"
	archiveHeaderSize    = 120
	archiveEntrySize     = 64
	archivePageEntries   = 64
	// MaxArchiveSegments gives a 128 GiB decoded budget at the normal 2 MiB
	// block target. Each publication still stages at most MaxSegments blocks.
	MaxArchiveSegments = 65536
	// MaxManifestBytes bounds any supported selected manifest. Legacy JSON
	// manifests and publication intents retain their smaller limits.
	MaxManifestBytes = archiveHeaderSize + MaxArchiveSegments*archiveEntrySize +
		(MaxArchiveSegments/archivePageEntries+1)*sha256.Size
)

var archiveOrder = binary.LittleEndian

// ArchiveBounds returns the contiguous append-ordinal interval represented by
// a newly sealed entry, starting at first. Legacy entries have no such bound.
func (s Segment) ArchiveBounds(first uint64) (end uint64, sealed bool) {
	return first + uint64(s.ArchiveRows), s.ArchiveRows != 0
}

func encodeArchiveManifest(m *Manifest) ([]byte, [32]byte, error) {
	if err := validateArchiveManifest(*m); err != nil {
		return nil, [32]byte{}, err
	}
	n := len(m.Segments)
	b := make([]byte, archiveManifestSize(n))
	copy(b, archiveManifestMagic)
	_, _ = hex.Decode(b[8:40], []byte(m.Advance.Generation))
	archiveOrder.PutUint64(b[40:48], uint64(m.Advance.CoveredOffset))
	archiveOrder.PutUint64(b[48:56], m.Advance.NextOrdinal)
	archiveOrder.PutUint64(b[56:64], uint64(m.CoveredOffset))
	archiveOrder.PutUint64(b[64:72], m.NextOrdinal)
	_, _ = hex.Decode(b[72:104], []byte(m.Advance.ConsumedSHA256))
	archiveOrder.PutUint32(b[104:108], uint32(n))
	archiveOrder.PutUint32(b[108:112], uint32(m.LegacySegments))
	archiveOrder.PutUint64(b[112:120], m.LegacyRows)
	at := archiveHeaderSize
	for first := 0; first < n; first += archivePageEntries {
		page := m.Segments[first:min(first+archivePageEntries, n)]
		begin := at
		for _, s := range page {
			e := b[at : at+archiveEntrySize]
			_, _ = hex.Decode(e[:16], []byte(s.Name[len(segmentPrefix):]))
			_, _ = hex.Decode(e[16:48], []byte(s.SHA256))
			archiveOrder.PutUint32(e[48:52], uint32(s.Size))
			archiveOrder.PutUint32(e[52:56], uint32(s.DecodedSize))
			archiveOrder.PutUint32(e[56:60], s.ArchiveRows)
			at += archiveEntrySize
		}
		sum := sha256.Sum256(b[begin:at])
		copy(b[at:], sum[:])
		at += sha256.Size
	}
	id := sha256.Sum256(b[:at])
	copy(b[at:], id[:])
	return b, id, nil
}

func archiveManifestSize(n int) int {
	pages := (n + archivePageEntries - 1) / archivePageEntries
	return archiveHeaderSize + n*archiveEntrySize + (pages+1)*sha256.Size
}

func decodeArchiveManifest(b []byte) (*Manifest, [32]byte, error) {
	if len(b) < archiveHeaderSize+sha256.Size {
		return nil, [32]byte{}, fmt.Errorf("%w: truncated archive manifest", ErrIntegrity)
	}
	n := int(archiveOrder.Uint32(b[104:108]))
	legacy := int(archiveOrder.Uint32(b[108:112]))
	if n <= 0 || n > MaxArchiveSegments || len(b) != archiveManifestSize(n) || legacy > MaxSegments || legacy >= n {
		return nil, [32]byte{}, fmt.Errorf("%w: invalid archive catalog size", ErrIntegrity)
	}
	payload := b[:len(b)-sha256.Size]
	id := sha256.Sum256(payload)
	if id != [32]byte(b[len(payload):]) {
		return nil, [32]byte{}, fmt.Errorf("%w: archive manifest digest mismatch", ErrIntegrity)
	}
	m := &Manifest{
		Version: 3, CoveredOffset: int64(archiveOrder.Uint64(b[56:64])), NextOrdinal: archiveOrder.Uint64(b[64:72]),
		LegacySegments: legacy, LegacyRows: archiveOrder.Uint64(b[112:120]),
		Segments: make([]Segment, n),
		Advance: &Advance{
			Generation: hex.EncodeToString(b[8:40]), CoveredOffset: int64(archiveOrder.Uint64(b[40:48])),
			NextOrdinal: archiveOrder.Uint64(b[48:56]), ConsumedSHA256: hex.EncodeToString(b[72:104]),
		},
	}
	at := archiveHeaderSize
	for first := 0; first < n; first += archivePageEntries {
		page := m.Segments[first:min(first+archivePageEntries, n)]
		size := len(page) * archiveEntrySize
		entries := b[at : at+size]
		at += size
		if sha256.Sum256(entries) != [32]byte(b[at:at+sha256.Size]) {
			return nil, [32]byte{}, fmt.Errorf("%w: archive catalog page digest mismatch", ErrIntegrity)
		}
		at += sha256.Size
		for i := range page {
			e := entries[i*archiveEntrySize : (i+1)*archiveEntrySize]
			if archiveOrder.Uint32(e[60:64]) != 0 {
				return nil, [32]byte{}, fmt.Errorf("%w: invalid archive catalog entry", ErrIntegrity)
			}
			page[i] = Segment{
				Name: segmentPrefix + hex.EncodeToString(e[:16]), SHA256: hex.EncodeToString(e[16:48]),
				Size: int64(archiveOrder.Uint32(e[48:52])), DecodedSize: int64(archiveOrder.Uint32(e[52:56])),
				ArchiveRows: archiveOrder.Uint32(e[56:60]),
			}
		}
	}
	if err := validateArchiveManifest(*m); err != nil {
		return nil, [32]byte{}, err
	}
	return m, id, nil
}

func validateArchiveManifest(m Manifest) error {
	a := m.Advance
	if a == nil || !validPublicationBoundary(a.CoveredOffset, a.NextOrdinal, a.Generation) ||
		!lowercaseDigest(a.ConsumedSHA256) || m.CoveredOffset <= a.CoveredOffset ||
		m.CoveredOffset-a.CoveredOffset < 17 || m.NextOrdinal <= a.NextOrdinal ||
		m.LegacySegments < 0 || m.LegacySegments > MaxSegments || m.LegacySegments >= len(m.Segments) ||
		m.LegacyRows > a.NextOrdinal || (m.LegacyRows == 0) != (m.LegacySegments == 0) {
		return fmt.Errorf("%w: invalid archive checkpoint transition", ErrIntegrity)
	}
	if err := validateSegmentList(m); err != nil {
		return err
	}
	if err := validateSegmentList(Manifest{Segments: m.Segments[:m.LegacySegments], NextOrdinal: m.LegacyRows}); err != nil {
		return err
	}
	for _, s := range m.Segments[:m.LegacySegments] {
		if s.ArchiveRows != 0 {
			return fmt.Errorf("%w: legacy block has an archive extent", ErrIntegrity)
		}
	}
	next := m.LegacyRows
	aligned := next == a.NextOrdinal
	for _, s := range m.Segments[m.LegacySegments:] {
		end, sealed := s.ArchiveBounds(next)
		if !sealed || end <= next || end > m.NextOrdinal || uint64(s.ArchiveRows) > uint64((s.rawSize()-blockHeaderSize)/blockRowSize) {
			return fmt.Errorf("%w: invalid archive ordinal extent", ErrIntegrity)
		}
		next = end
		aligned = aligned || next == a.NextOrdinal
	}
	if next != m.NextOrdinal || !aligned {
		return fmt.Errorf("%w: archive catalog does not cover checkpoint ordinals", ErrIntegrity)
	}
	return nil
}
