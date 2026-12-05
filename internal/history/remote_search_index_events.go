package history

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

type remoteEventFilterKey struct{}

const remoteEventStride = 0x9e3779b97f4a7c15

// WithRemoteEventFilter supplies the complete filter to archived runs in
// a retained candidate scan. The caller still verifies each projected match.
func WithRemoteEventFilter(ctx context.Context, filter ingest.OCSFFilter) context.Context {
	return context.WithValue(ctx, remoteEventFilterKey{}, remoteEventKeys(filter))
}

func remoteSearchHasBit(bitmap []byte, key uint64) bool {
	bit := rawWindowBit(key, len(bitmap))
	return bitmap[bit/8]&(1<<(bit%8)) != 0
}

// Each typed field has its own key space. A positive group may contain the
// requested values in different rows. The projector and Matches decide
// whether a single original satisfies the full conjunction.
type remoteEventProbes struct {
	keys  [10]uint64
	count int
}

func remoteEventKeys(filter ingest.OCSFFilter) remoteEventProbes {
	var p remoteEventProbes
	p.addNumber(1, filter.ClassUID)
	p.addText(2, filter.User)
	p.addNumber(3, filter.Status)
	p.addText(4, filter.Path)
	p.addNumber(5, filter.Code)
	p.addText(6, filter.SourceIP)
	p.addNumber(7, filter.ActivityID)
	p.addText(8, filter.ActorUID)
	p.addText(9, filter.UserUID)
	p.addText(10, filter.CommandLine)
	return p
}

func (p *remoteEventProbes) addNumber(field uint64, value int) {
	if value != 0 {
		p.add(field, uint64(value))
	}
}

func (p *remoteEventProbes) addText(field uint64, value string) {
	if value != "" {
		sum := sha256.Sum256([]byte(value))
		p.add(field, binary.LittleEndian.Uint64(sum[:]))
	}
}

func (p *remoteEventProbes) add(field, value uint64) {
	p.keys[p.count] = value ^ field*remoteEventStride
	p.count++
}

func (p remoteEventProbes) mayMatch(g *remoteSearchGroup, legacy bool, work *store.QueryWork) (bool, error) {
	probes := uint64(p.count)
	if !legacy {
		probes *= 2
	}
	if err := work.Charge(probes); err != nil {
		return false, err
	}
	for _, key := range p.keys[:p.count] {
		if !remoteSearchHasBit(g.Events[:], key) ||
			!legacy && !remoteSearchHasBit(g.Events[:], key+remoteEventStride) {
			return false, nil
		}
	}
	return true, nil
}

func (g *remoteSearchGroup) addEvent(event ingest.OCSFEvent) {
	p := remoteEventKeys(ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{
			ClassUID: event.ClassUID, User: event.User, Status: event.Status, Path: event.Path, Code: event.Code,
		},
		SourceIP: event.SourceIP, ActivityID: event.ActivityID, ActorUID: event.ActorUID, UserUID: event.UserUID,
		CommandLine: event.CommandLine,
	})
	// In high-cardinality fields such as account names, one occupied
	// slot often occurs by chance. Use two probes at the same bitmap width.
	for _, key := range p.keys[:p.count] {
		for i := range uint64(2) {
			bit := rawWindowBit(key+i*remoteEventStride, len(g.Events))
			g.Events[bit/8] |= 1 << (bit % 8)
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
