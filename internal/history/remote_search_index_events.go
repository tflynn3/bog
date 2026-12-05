package history

import (
	"crypto/sha256"
	"encoding/binary"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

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

// A request reuses its probes across groups. Only an index built under the
// captured mapping can rule out an event under that mapping.
type remoteEventPruner struct {
	mapping [sha256.Size]byte
	filter  *ingest.OCSFFilter
	probes  remoteEventProbes
	posting uint64
	ready   bool
}

func (p *remoteEventPruner) mayMatch(index *remoteSearchIndex, g *remoteSearchGroup, work *store.QueryWork) (bool, error) {
	if p.filter == nil || index.header.Mapping != p.mapping {
		return true, nil
	}
	if !p.ready {
		f := p.filter
		if err := work.Charge(uint64(len(f.User)), uint64(len(f.Path)), uint64(len(f.SourceIP)),
			uint64(len(f.ActorUID)), uint64(len(f.UserUID)), uint64(len(f.CommandLine))); err != nil {
			return false, err
		}
		p.probes = remoteEventKeys(*f)
		// The non-address posting preserves the combinations for SSH and
		// HTTP and the exact command key for process events. The typed
		// probes still cover the address and every other supplied field.
		withoutIP := *f
		withoutIP.SourceIP = ""
		p.posting, p.ready = withoutIP.IndexKey(), true
	}
	if err := work.Charge(uint64(p.probes.count)); err != nil {
		return false, err
	}
	for _, key := range p.probes.keys[:p.probes.count] {
		if !remoteSearchHasBit(g.Events[:], key) {
			return false, nil
		}
	}
	return g.mayHaveEventPosting(p.posting, work)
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
	p.keys[p.count] = value ^ field*0x9e3779b97f4a7c15
	p.count++
}

func (g *remoteSearchGroup) addEvent(event ingest.OCSFEvent) {
	p := remoteEventKeys(ingest.OCSFFilter{
		EventFilter: ingest.EventFilter{
			ClassUID: event.ClassUID, User: event.User, Status: event.Status, Path: event.Path, Code: event.Code,
		},
		SourceIP: event.SourceIP, ActivityID: event.ActivityID, ActorUID: event.ActorUID, UserUID: event.UserUID,
		CommandLine: event.CommandLine,
	})
	for _, key := range p.keys[:p.count] {
		bit := rawWindowBit(key, len(g.Events))
		g.Events[bit/8] |= 1 << (bit % 8)
	}
	var postings [ingest.MaxEventPostings]ingest.Posting
	for _, post := range event.AppendPostings(postings[:0], time.Time{}, 0, 0, 0, 0) {
		for i := range uint64(4) {
			bit := rawWindowBit(post.Key+i*0x9e3779b97f4a7c15, len(g.Keys))
			g.Keys[bit/8] |= 1 << (bit % 8)
		}
	}
}

func (g *remoteSearchGroup) mayHavePosting(key uint64) bool {
	for i := range uint64(4) {
		if !remoteSearchHasBit(g.Keys[:], key+i*0x9e3779b97f4a7c15) {
			return false
		}
	}
	return true
}

func (g *remoteSearchGroup) mayHaveEventPosting(key uint64, work *store.QueryWork) (bool, error) {
	if err := work.Charge(4); err != nil {
		return false, err
	}
	return g.mayHavePosting(key), nil
}
