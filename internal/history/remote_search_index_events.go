package history

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

type remoteEventFilterKey struct{}

const remoteEventStride = 0x9e3779b97f4a7c15

// WithRemoteEventFilter supplies the complete filter to archived runs in
// a retained candidate scan. The caller still verifies each projected match.
func WithRemoteEventFilter(ctx context.Context, filter ingest.OCSFFilter) context.Context {
	return context.WithValue(ctx, remoteEventFilterKey{}, makeRemoteEventProbes(filter))
}

func remoteSearchHasBit(bitmap []byte, key uint64) bool {
	bit := rawWindowBit(key, len(bitmap))
	return bitmap[bit/8]&(1<<(bit%8)) != 0
}

// Each typed field has its own key space. Version 4 also records selected
// pairs from the same event. A positive probe still requires exact projection
// and verification against the captured original.
type remoteEventProbes struct {
	fields     [10]uint64
	pairs      [3]uint64
	fieldCount int
	pairCount  int
}

const (
	remoteClass = 1 + iota
	remoteUser
	remoteStatus
	remotePath
	remoteCode
	remoteIP
	remoteActivity
	remoteActor
	remoteUserUID
	remoteCommand
	remoteFieldLimit
)

func makeRemoteEventProbes(filter ingest.OCSFFilter) remoteEventProbes {
	fieldValues := [remoteFieldLimit]uint64{
		remoteClass: uint64(filter.ClassUID), remoteUser: remoteEventText(filter.User),
		remoteStatus: uint64(filter.Status), remotePath: remoteEventText(filter.Path),
		remoteCode: uint64(filter.Code), remoteIP: remoteEventText(filter.SourceIP),
		remoteActivity: uint64(filter.ActivityID), remoteActor: remoteEventText(filter.ActorUID),
		remoteUserUID: remoteEventText(filter.UserUID), remoteCommand: remoteEventText(filter.CommandLine),
	}
	var p remoteEventProbes
	for field, value := range fieldValues {
		if value != 0 {
			p.fields[p.fieldCount] = value ^ uint64(field)*remoteEventStride
			p.fieldCount++
		}
	}
	var primary int
	var qualifiers [3]int
	switch filter.ClassUID {
	case ingest.Authentication:
		primary, qualifiers = remoteUser, [3]int{remoteStatus, remoteIP}
	case ingest.HTTPActivity:
		primary, qualifiers = remotePath, [3]int{remoteCode, remoteIP}
	case ingest.ProcessActivity:
		primary, qualifiers = remoteCommand, [3]int{remoteActor, remoteStatus, remoteIP}
	case ingest.AccountChange:
		primary, qualifiers = remoteUser, [3]int{remoteUserUID, remoteActivity, remoteIP}
	}
	if value := fieldValues[primary]; value != 0 {
		for _, field := range qualifiers {
			if other := fieldValues[field]; other != 0 {
				domain := uint64(filter.ClassUID)<<8 | uint64(field)
				p.pairs[p.pairCount] = domain*remoteEventStride ^ value ^ bits.RotateLeft64(other, 29)
				p.pairCount++
			}
		}
	}
	return p
}

func remoteEventText(value string) uint64 {
	if value == "" {
		return 0
	}
	sum := sha256.Sum256([]byte(value))
	// A zero hash omits the probe on both build and read. Exact
	// verification still checks the complete text.
	return binary.LittleEndian.Uint64(sum[:])
}

func (p remoteEventProbes) mayMatch(g *remoteSearchGroup, magic string, work *store.QueryWork) (bool, error) {
	n := 2
	if magic == remoteSearchMagicV2 {
		n = 1
	}
	if ok, err := matchRemoteEventKeys(g.Events[:], p.fields[:p.fieldCount], n, work); !ok || err != nil {
		return ok, err
	}
	if magic == remoteSearchMagic {
		return matchRemoteEventKeys(g.Events[:], p.pairs[:p.pairCount], n, work)
	}
	return true, nil
}

func matchRemoteEventKeys(bitmap []byte, keys []uint64, n int, work *store.QueryWork) (bool, error) {
	if err := work.Charge(uint64(len(keys) * n)); err != nil {
		return false, err
	}
	for _, key := range keys {
		for i := range uint64(n) {
			if !remoteSearchHasBit(bitmap, key+i*remoteEventStride) {
				return false, nil
			}
		}
	}
	return true, nil
}

func (g *remoteSearchGroup) addEvent(event ingest.OCSFEvent) {
	p := makeRemoteEventProbes(ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{
			ClassUID: event.ClassUID, User: event.User, Status: event.Status, Path: event.Path, Code: event.Code,
		},
		SourceIP: event.SourceIP, ActivityID: event.ActivityID, ActorUID: event.ActorUID, UserUID: event.UserUID,
		CommandLine: event.CommandLine,
	})
	// In high-cardinality fields such as account names, one occupied
	// slot often occurs by chance. Use two probes at the same bitmap width.
	for _, keys := range [...][]uint64{p.fields[:p.fieldCount], p.pairs[:p.pairCount]} {
		for _, key := range keys {
			for i := range uint64(2) {
				bit := rawWindowBit(key+i*remoteEventStride, len(g.Events))
				g.Events[bit/8] |= 1 << (bit % 8)
			}
		}
	}
	var postings [ingest.MaxEventPostings]ingest.Posting
	for _, post := range event.AppendPostings(postings[:0], time.Time{}, 0, 0, 0, 0) {
		for i := range uint64(4) {
			bit := rawWindowBit(post.Key+i*remoteEventStride, len(g.Keys))
			g.Keys[bit/8] |= 1 << (bit % 8)
		}
	}
}

func (g *remoteSearchGroup) mayHavePosting(key uint64) bool {
	for i := range uint64(4) {
		if !remoteSearchHasBit(g.Keys[:], key+i*remoteEventStride) {
			return false
		}
	}
	return true
}
