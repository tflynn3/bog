package checkpoint

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestPagedArchiveManifestAboveLegacyLimit(t *testing.T) {
	const count = 4200
	m := &Manifest{
		Version: 3, CoveredOffset: 8 + 17*count, NextOrdinal: count, LegacySegments: 1, LegacyRows: 1,
		Advance: &Advance{Generation: digest([]byte("prior")), CoveredOffset: 8 + 17*(count-1), NextOrdinal: count - 1,
			ConsumedSHA256: digest([]byte("frame"))},
		Segments: make([]Segment, count),
	}
	for i := range m.Segments {
		m.Segments[i] = Segment{Name: fmt.Sprintf("bog-segment-%032x", i), SHA256: digest([]byte{byte(i)}), Size: blockHeaderSize + blockRowSize}
		if i != 0 {
			m.Segments[i].ArchiveRows = 1
		}
	}
	b, id, err := encodeManifest(m)
	requirePublicationOK(t, err)
	if len(b) <= maxManifestSize {
		t.Fatalf("fixture has %d bytes, want more than legacy limit", len(b))
	}
	got, gotID, err := DecodeManifest(b)
	requirePublicationOK(t, err)
	if id != gotID || !reflect.DeepEqual(got, m) {
		t.Fatal("archive round trip changed identity or segment entries")
	}
	damaged := bytes.Clone(b)
	damaged[archiveHeaderSize+archiveEntrySize*archivePageEntries+sha256.Size] ^= 1
	id = sha256.Sum256(damaged[:len(damaged)-sha256.Size])
	copy(damaged[len(damaged)-sha256.Size:], id[:])
	if _, _, err := DecodeManifest(damaged); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("accepted selector with damaged page and valid outer digest: %v", err)
	}
	for _, change := range []func(*Manifest){
		func(m *Manifest) { m.Segments[4] = m.Segments[5] },
		func(m *Manifest) { m.Segments[4].ArchiveRows++ },
		func(m *Manifest) { m.Segments[0].ArchiveRows = 1 },
		func(m *Manifest) { m.Advance.NextOrdinal = 0 },
	} {
		next := *m
		next.Segments = append([]Segment(nil), m.Segments...)
		advance := *m.Advance
		next.Advance = &advance
		change(&next)
		if _, _, err := encodeManifest(&next); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("invalid archive ordinal layout: %v", err)
		}
	}
}
