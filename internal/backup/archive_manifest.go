package backup

import (
	"crypto/sha256"
	"encoding/hex"
)

const (
	archiveMagic       = "BOGARC03"
	archiveHeaderBytes = 120
	archiveEntryBytes  = 64
	archivePageEntries = 64
	archiveLimit       = 65536
	maxArchiveManifest = archiveHeaderBytes + archiveEntryBytes*archiveLimit + (archiveLimit/archivePageEntries+1)*sha256.Size
)

// This reader validates the archive selector independently of the running
// checkpoint publisher. The bundle metadata pins the exact selector digest.
func readArchiveManifest(b []byte, p Point) (manifest, error) {
	var m manifest
	if len(b) < archiveHeaderBytes+sha256.Size {
		return m, corrupt("truncated archive selector")
	}
	n := int(little.Uint32(b[104:108]))
	legacy := int(little.Uint32(b[108:112]))
	if n <= 0 || n > archiveLimit || legacy > segmentLimit || legacy >= n ||
		len(b) != archiveHeaderBytes+n*archiveEntryBytes+((n+archivePageEntries-1)/archivePageEntries+1)*sha256.Size {
		return m, corrupt("invalid archive catalog size")
	}
	cut := len(b) - sha256.Size
	if sha256.Sum256(b[:cut]) != p.Generation || [32]byte(b[cut:]) != p.Generation {
		return m, corrupt("invalid archive selector identity")
	}
	oldOffset, oldRows := int64(little.Uint64(b[40:48])), little.Uint64(b[48:56])
	nextOffset, nextRows := int64(little.Uint64(b[56:64])), little.Uint64(b[64:72])
	legacyRows := little.Uint64(b[112:120])
	if nextOffset != p.CoveredOffset || nextRows != p.NextOrdinal || p.CommittedEnd < nextOffset ||
		!validCheckpointBoundary(oldOffset, oldRows) || nextOffset <= oldOffset || nextOffset-oldOffset < 17 ||
		oldRows >= nextRows || legacyRows > oldRows || (legacy == 0) != (legacyRows == 0) {
		return m, corrupt("invalid archive checkpoint transition")
	}
	m = manifest{Version: 3, CoveredOffset: nextOffset, NextOrdinal: nextRows, legacyRows: legacyRows, Segments: make([]segment, n)}
	at, next := archiveHeaderBytes, legacyRows
	aligned := next == oldRows
	seen := make(map[string]bool, n)
	var legacyCapacity uint64
	for first := 0; first < n; first += archivePageEntries {
		page := m.Segments[first:min(first+archivePageEntries, n)]
		size := len(page) * archiveEntryBytes
		data := b[at : at+size]
		at += size
		if sha256.Sum256(data) != [32]byte(b[at:at+sha256.Size]) {
			return manifest{}, corrupt("invalid archive page checksum")
		}
		at += sha256.Size
		for i := range page {
			e := data[i*archiveEntryBytes : (i+1)*archiveEntryBytes]
			s := segment{
				Name: segmentPrefix + hex.EncodeToString(e[:16]), SHA256: hex.EncodeToString(e[16:48]),
				Size: int64(little.Uint32(e[48:52])), DecodedSize: int64(little.Uint32(e[52:56])),
				archiveRows: uint64(little.Uint32(e[56:60])),
			}
			if little.Uint32(e[60:64]) != 0 || seen[s.Name] || s.Size <= blockHeader || s.rawSize() < blockHeader+rowHeader ||
				s.rawSize() > blockLimit || s.DecodedSize != 0 && s.DecodedSize <= s.Size {
				return manifest{}, corrupt("invalid archive catalog entry")
			}
			seen[s.Name] = true
			rows := uint64((s.rawSize() - blockHeader) / rowHeader)
			if first+i < legacy {
				if s.archiveRows != 0 {
					return manifest{}, corrupt("legacy block has an archive extent")
				}
				legacyCapacity += rows
			} else {
				if s.archiveRows == 0 || s.archiveRows > rows || s.archiveRows > nextRows-next {
					return manifest{}, corrupt("invalid archive ordinal extent")
				}
				s.archiveFirst = next
				next += s.archiveRows
				aligned = aligned || next == oldRows
			}
			page[i] = s
		}
	}
	if next != nextRows || !aligned || legacyRows < uint64(legacy) || legacyRows > legacyCapacity {
		return manifest{}, corrupt("incomplete archive catalog coverage")
	}
	return m, nil
}
