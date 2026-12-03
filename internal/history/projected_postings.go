package history

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
	"os"
	"slices"
	"sort"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// Retain two decoder workspaces between scans. A busy workspace never blocks
// admission, and concurrent scans still reserve their own full scratch bound.
var eventCandidateScratchPool = make(chan *EventCandidateScratch, 2)

// The compatibility index stores each key in chronological row order. A
// reference reuses the projection's time, ordinal, and raw locator.
type projectedPosting struct {
	key uint64
	row int
}

func (p projectedPosting) less(q projectedPosting) bool {
	return p.key < q.key || p.key == q.key && p.row < q.row
}

func encodeProjectionPostings(dst []byte, posts []ingest.Posting) []byte {
	var prev ingest.Posting
	for _, post := range posts {
		dst = binary.AppendUvarint(dst, post.Key-prev.Key)
		dst = binary.AppendVarint(dst, int64(post.Check>>3)-int64(prev.Check>>3))
		prev = post
	}
	return dst
}

func decodeProjectionPostings(in *projectInput, dst []projectedPosting, rows int) bool {
	var prev projectedPosting
	for i := range dst {
		key := prev.key + in.unsigned()
		delta := in.signed()
		if in.bad || key < prev.key || delta <= -int64(rows) || delta >= int64(rows) {
			return false
		}
		row := prev.row + int(delta)
		if row < 0 || row >= rows {
			return false
		}
		prev = projectedPosting{key, row}
		dst[i] = prev
	}
	return len(in.data) == 0
}

// EventCandidateScratch is shared by serial seeks and reads while all
// participating Readers remain pinned. It keeps one reference page, one
// typed page, and one raw restart, regardless of the number of segments.
type EventCandidateScratch struct {
	postIndex, locatorIndex *projectedIndex
	postPage, locatorPage   projectedPage
	postDirectory           projectionDirectoryWindow
	locatorDirectory        projectionDirectoryWindow
	locatorStat             os.FileInfo
	posts, locators         projectionCodec
	rangeStat               os.FileInfo
	rangePage               projectedPage
	keyRanges               [postingPageRows]projectedKeyRange
	refs                    [postingPageRows]projectedPosting
	dense                   [postingPageRows]densePostingRef
	states                  [projectedPageRows]projectionState
	offsets                 [projectedPageRows]int
	located                 int
	data                    []byte
	resolved                resolvedEventProjection
	raw                     eventLineReader
}

// A candidate's inline projection can also supply the typed predicate
// check. Keep only the last value, since runs can be interleaved.
type resolvedEventProjection struct {
	index   *projectedIndex
	posting ingest.Posting
	event   ingest.OCSFEvent
}

// AcquireEventCandidateScratch borrows a workspace for one scan. Call Release
// after consuming all its runs and before releasing their Readers.
func AcquireEventCandidateScratch() *EventCandidateScratch {
	select {
	case scratch := <-eventCandidateScratchPool:
		return scratch
	default:
		return new(EventCandidateScratch)
	}
}

func (s *EventCandidateScratch) Release() {
	// Cached locator data has no reference to the view or its mapping.
	// The next scan rechecks the sidecar before reusing it.
	s.postIndex, s.locatorIndex = nil, nil
	s.postDirectory.index, s.locatorDirectory.index = nil, nil
	s.resolved = resolvedEventProjection{}
	s.raw.release()
	select {
	case eventCandidateScratchPool <- s:
	default:
		s.Close()
	}
}

func (s *EventCandidateScratch) Close() {
	if s.posts.decoder != nil {
		s.posts.decoder.Close()
	}
	if s.locators.decoder != nil {
		s.locators.decoder.Close()
	}
	*s = EventCandidateScratch{}
}

type projectedPostings struct {
	index     *projectedIndex
	segment   *segment
	scratch   *EventCandidateScratch
	work      *store.QueryWork
	next      uint64
	scanRange bool // Bulk key ranges bypass the shared exact lookup cache.
}

const eventTimeCandidates = 8

// Prune short time windows before probing postings, which can require
// decoding several unrelated locator pages to recover their comparison keys.
// Try at most one locator page and keep only a few value locators per run.
// Address keys already have a seek path that does not reconstruct other keys.
func (p projectedPostings) pruneByTime(ctx context.Context, run *ingest.EventRun, key uint64, filter ingest.EventFilter, start, end time.Time) error {
	pageID, err := p.index.findPage(false, p.work, func(page projectedPage) bool { return page.lastTime.Before(start) })
	if err != nil {
		return err
	}
	if pageID == p.index.pageCount(false) {
		run.Count = 0
		return nil
	}
	page, err := p.index.pageAt(pageID, false, p.work)
	if err != nil {
		return err
	}
	if pageID+1 < p.index.pageCount(false) && page.lastTime.Before(end) {
		return nil
	}
	if err := p.loadLocatorPage(page); err != nil {
		return err
	}
	// states[i+1] is the metadata after row i. A nearby lookup can
	// skip the known prefix without decoding each preceding projection.
	s := p.scratch
	if err := p.work.Charge(uint64(bits.Len(uint(s.located)))); err != nil {
		return err
	}
	startSec, startNanos := start.Unix(), int64(start.Nanosecond())
	lower := sort.Search(s.located, func(i int) bool {
		state := s.states[i+1]
		return state.sec > startSec || state.sec == startSec && state.nanos >= startNanos
	})

	var candidates [eventTimeCandidates]ingest.Posting
	n, examined := 0, 0
	for id := page.first + lower; id < page.first+page.count; id++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.work.Charge(1); err != nil {
			return err
		}
		row, err := p.row(id, true, false)
		if err != nil {
			return err
		}
		if !row.key.Time.Before(end) {
			break
		}
		if row.key.Time.Before(start) {
			continue
		}
		if examined == len(candidates) {
			return nil
		}
		examined++
		row, err = p.row(id, true, true)
		if err != nil {
			return err
		}
		if filter.Matches(row.event.Event) {
			candidates[n] = row.posting(key, id)
			n++
		}
	}
	run.Count = n
	run.SeekKey, run.ReadCandidate = nil, nil
	if n != 0 {
		matches := slices.Clone(candidates[:n])
		run.ReadPosting = func(i int) (ingest.Posting, error) { return matches[i], nil }
	}
	return nil
}

func (p projectedPostings) readCandidate(at int, key uint64, work *store.QueryWork) (ingest.Posting, error) {
	if err := work.Charge(1); err != nil {
		return ingest.Posting{}, err
	}
	return p.posting(at, key, true)
}

func (p projectedPostings) readPosting(at int) (ingest.Posting, error) {
	return p.posting(at, 0, false)
}

func (p projectedPostings) seek(key uint64, start time.Time, work *store.QueryWork) (int, error) {
	row, err := p.firstRowAt(start, work)
	if err != nil || row == p.index.rows {
		return p.index.postings, err
	}
	// Rows are ordered by time and ordinal. Starting at the containing
	// page's first row avoids decoding any projection on an address miss.
	lower := projectedPosting{key, row}
	i, err := p.index.findPage(true, work, func(page projectedPage) bool { return page.lastPosting.less(lower) })
	if err != nil {
		return 0, err
	}
	if i == p.index.pageCount(true) {
		return p.index.postings, nil
	}
	page, err := p.index.pageAt(i, true, work)
	if err != nil {
		return 0, err
	}
	if page.firstKey > key {
		return p.index.postings, nil
	}
	lo, hi := page.first, page.first+page.count
	for lo < hi {
		if err := work.Charge(1); err != nil {
			return 0, err
		}
		mid := lo + (hi-lo)/2
		ref, err := p.reference(mid, key, true)
		if err != nil {
			return 0, err
		}
		if ref.less(lower) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (p projectedPostings) reference(at int, target uint64, keyed bool) (projectedPosting, error) {
	page, err := p.postingPageAt(at)
	if err != nil {
		return projectedPosting{}, err
	}
	if keyed && target < page.firstKey {
		return projectedPosting{key: page.firstKey}, nil
	}
	if keyed && target > page.lastPosting.key {
		return page.lastPosting, nil
	}
	ref, err := p.postingReference(page, at)
	if err != nil {
		return projectedPosting{}, err
	}
	if !p.index.dense {
		return projectedPosting{ref.key, ref.row}, nil
	}
	if page.firstKey == page.lastPosting.key {
		return projectedPosting{page.firstKey, ref.row}, nil
	}
	if ref.selector == ingest.SourceIPSelector || target&ingest.SourceIPKeyBit != 0 {
		// Every legacy key sorts below the address range, so an address
		// seek never reads the unrelated legacy projection.
		return projectedPosting{ref.key, ref.row}, nil
	}
	row, err := p.row(ref.row, true, true)
	if err != nil {
		return projectedPosting{}, err
	}
	keys := eventProjectionKeys(row.event, nil)
	if ref.selector >= keys.count {
		return projectedPosting{}, corrupt(p.index.name, "invalid dense posting selector")
	}
	return projectedPosting{keys.keys[ref.selector], ref.row}, nil
}

func (p projectedPostings) firstRowAt(start time.Time, work *store.QueryWork) (int, error) {
	i, err := p.findLocatorPage(work, func(page projectedPage) bool { return page.lastTime.Before(start) })
	if err != nil || i == p.index.pageCount(false) {
		return p.index.rows, err
	}
	page, err := p.pageAt(i, false, work)
	return page.first, err
}

func (p projectedPostings) pageAt(at int, postings bool, work *store.QueryWork) (projectedPage, error) {
	if p.scanRange && p.index.directory != nil {
		window := &p.scratch.locatorDirectory
		if postings {
			window = &p.scratch.postDirectory
		}
		return window.pageAt(p.index, at, postings, work)
	}
	return p.index.pageAt(at, postings, work)
}

func (p projectedPostings) findLocatorPage(work *store.QueryWork, before func(projectedPage) bool) (int, error) {
	return findProjectedPage(p.index.pageCount(false), false, work, p.pageAt, before)
}

// classSeek uses the verified posting range and the last projection ID
// of each full posting page. A seek decodes references from at most the
// final page instead of opening and inflating a page at each midpoint.
func (p projectedPostings) classSeek(r projectedKeyRange) func(uint64, time.Time, *store.QueryWork) (int, error) {
	return func(_ uint64, start time.Time, work *store.QueryWork) (int, error) {
		if !start.After(p.segment.lo) || r.count <= eventTimeCandidates {
			return 0, nil
		}
		row, err := p.firstRowAt(start, work)
		if err != nil || row == p.index.rows {
			return r.count, err
		}
		end := r.first + r.count
		lo, hi := r.first/postingPageRows, (end-1)/postingPageRows
		if err := work.Charge(uint64(bits.Len(uint(hi - lo)))); err != nil {
			return 0, err
		}
		for lo < hi {
			mid := lo + (hi-lo)/2
			page, err := p.pageAt(mid, true, work)
			if err != nil {
				return 0, err
			}
			// mid is strictly before the last page. Its final posting
			// lies within the class range, even if its first does not.
			if page.lastPosting.row < row {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		page, err := p.postingPageAt(lo * postingPageRows)
		if err != nil {
			return 0, err
		}
		first, last := max(r.first, page.first), min(end, page.first+page.count)
		if err := work.Charge(uint64(bits.Len(uint(last - first)))); err != nil {
			return 0, err
		}
		for first < last {
			mid := first + (last-first)/2
			ref, err := p.postingReference(page, mid)
			if err != nil {
				return 0, err
			}
			if ref.row < row {
				first = mid + 1
			} else {
				last = mid
			}
		}
		return first - r.first, nil
	}
}

func (p projectedPostings) referenceAt(at int) (densePostingRef, error) {
	page, err := p.postingPageAt(at)
	if err != nil {
		return densePostingRef{}, err
	}
	return p.postingReference(page, at)
}

func (p projectedPostings) postingPageAt(at int) (projectedPage, error) {
	s := p.scratch
	if s.postIndex == p.index && at >= s.postPage.first && at < s.postPage.first+s.postPage.count {
		return s.postPage, nil
	}
	return p.pageAt(at/postingPageRows, true, p.work)
}

func (p projectedPostings) postingReference(page projectedPage, at int) (densePostingRef, error) {
	s := p.scratch
	if s.postIndex != p.index || s.postPage != page {
		if err := chargeProjectionPage(p.work, page); err != nil {
			return densePostingRef{}, err
		}
		s.postIndex = nil
		data, err := s.posts.decode(p.index.readAt, page)
		if err != nil {
			return densePostingRef{}, err
		}
		in := projectInput{data: data}
		var ok bool
		if p.index.dense {
			ok = decodeDensePostings(&in, s.dense[:page.count], p.index.rows)
		} else {
			ok = decodeProjectionPostings(&in, s.refs[:page.count], p.index.rows)
		}
		if !ok {
			return densePostingRef{}, corrupt(p.index.name, "invalid posting page")
		}
		s.postIndex, s.postPage = p.index, page
	}
	i := at - page.first
	if p.index.dense {
		return s.dense[i], nil
	}
	ref := s.refs[i]
	return densePostingRef{row: ref.row, key: ref.key}, nil
}

func (p projectedPostings) posting(at int, key uint64, keyed bool) (ingest.Posting, error) {
	ref, err := p.reference(at, key, keyed)
	if err != nil || keyed && ref.key != key {
		return ingest.Posting{Key: ref.key}, err
	}
	return p.resolvePosting(ref, ref.key&ingest.SourceIPKeyBit != 0)
}

func (p projectedPostings) resolvePosting(ref projectedPosting, exact bool) (ingest.Posting, error) {
	exact = exact && !p.scanRange
	var row projectedRow
	var cached bool
	var err error
	if exact {
		row, cached, err = p.cachedProjection(ref.row, p.work)
	}
	inline := p.scanRange && p.index.textCount() == 0
	if inline {
		p.scratch.resolved = resolvedEventProjection{}
	}
	if err == nil && !cached {
		row, err = p.row(ref.row, !inline, false)
	}
	if err != nil {
		return ingest.Posting{}, err
	}
	posting := row.posting(ref.key, ref.row)
	if inline {
		p.scratch.resolved = resolvedEventProjection{p.index, posting, row.event}
	}
	return posting, nil
}

func (r projectedRow) posting(key uint64, id int) ingest.Posting {
	offset, skip := r.at.Coordinates()
	return ingest.Posting{Key: key, Ordinal: r.key.Ordinal, Seconds: r.key.Time.Unix(),
		Nanos: uint32(r.key.Time.Nanosecond()), Offset: offset, Aux: skip, Check: uint32(id)}
}

func (p projectedPostings) project(post ingest.Posting, work *store.QueryWork) (ingest.OCSFEvent, error) {
	return p.projectPosting(post, work, post.Key&ingest.SourceIPKeyBit != 0)
}

func (p projectedPostings) projectExact(post ingest.Posting, work *store.QueryWork) (ingest.OCSFEvent, error) {
	return p.projectPosting(post, work, true)
}

func (p projectedPostings) projectPosting(post ingest.Posting, work *store.QueryWork, exact bool) (ingest.OCSFEvent, error) {
	if err := work.Charge(1); err != nil {
		return ingest.OCSFEvent{}, err
	}
	if p.scanRange {
		if resolved := &p.scratch.resolved; resolved.index == p.index && resolved.posting == post {
			return resolved.event, nil
		}
		exact = false
	}
	id := int(post.Check)
	if exact {
		if row, ok, err := p.cachedProjection(id, work); ok || err != nil {
			return row.event, err
		}
	}
	row, err := p.row(id, false, false)
	if err == nil && exact {
		p.rememberProjection(id, row)
	}
	return row.event, err
}

func (p projectedPostings) row(row int, skipText, keyText bool) (projectedRow, error) {
	s := p.scratch
	if s.locatorIndex != p.index || row < s.locatorPage.first || row >= s.locatorPage.first+s.locatorPage.count {
		if err := p.loadLocators(row); err != nil {
			return projectedRow{}, err
		}
	}
	i := row - s.locatorPage.first
	if i > s.located {
		if err := p.advanceLocators(i); err != nil {
			return projectedRow{}, err
		}
	}
	state := s.states[i]
	in := projectInput{data: s.data[s.offsets[i]:], index: p.index, work: p.work, skipText: skipText, keyText: keyText}
	if !skipText {
		in.read = p.index.readAt
	}
	r, err := state.decode(&in, p.segment, p.next)
	if in.err != nil {
		return projectedRow{}, in.err
	}
	// Extend the known prefix when decoding the next row anyway.
	if err == nil && i == s.located && i+1 < s.locatorPage.count {
		s.located++
		s.states[i+1], s.offsets[i+1] = state, len(s.data)-len(in.data)
	}
	return r, err
}

func (p projectedPostings) loadLocators(row int) error {
	i, err := p.findLocatorPage(p.work, func(page projectedPage) bool { return page.first+page.count <= row })
	if err != nil {
		return err
	}
	if i == p.index.pageCount(false) {
		return corrupt(p.index.name, "invalid projection reference")
	}
	page, err := p.pageAt(i, false, p.work)
	if err != nil {
		return err
	}
	return p.loadLocatorPage(page)
}

func (p projectedPostings) loadLocatorPage(page projectedPage) error {
	s := p.scratch
	if s.locatorIndex == p.index && s.locatorPage == page {
		return nil
	}
	if err := p.work.Charge(uint64(page.count)); err != nil {
		return err
	}
	s.locatorIndex = nil
	if s.locatorStat != nil && s.locatorPage == page && sameSegment(s.locatorStat, p.index.stat) {
		if err := p.index.checkCachedIdentity(); err != nil {
			return err
		}
		s.locatorIndex = p.index
		return nil
	}
	if err := chargeProjectionPage(p.work, page); err != nil {
		return err
	}
	s.locatorStat = nil
	data, err := s.locators.decode(p.index.readAt, page)
	if err != nil {
		return err
	}
	s.data, s.located = data, 0
	s.states[0], s.offsets[0] = projectionState{}, 0
	s.locatorIndex, s.locatorStat, s.locatorPage = p.index, p.index.stat, page
	return nil
}

// A selective lookup only needs the prefix leading up to its candidate.
// Extend that prefix at most once per row while this page stays in scratch.
func (p projectedPostings) advanceLocators(to int) error {
	s := p.scratch
	state := s.states[s.located]
	in := projectInput{data: s.data[s.offsets[s.located]:], index: p.index, skipText: true}
	for s.located < to {
		if _, err := state.decode(&in, p.segment, p.next); err != nil {
			return err
		}
		s.located++
		s.states[s.located], s.offsets[s.located] = state, len(s.data)-len(in.data)
	}
	return nil
}

// Dense posting pages delta-code (projection index, selector). Address
// references also delta-code their key so seeks need no projection reads.
type densePostingRef struct {
	row      int
	selector uint8
	key      uint64
}

func encodeDensePostings(dst []byte, posts []ingest.Posting) []byte {
	var previous int64
	lastIP := ingest.SourceIPKeyBit
	for _, post := range posts {
		current := int64(post.Check)
		dst = binary.AppendVarint(dst, current-previous)
		previous = current
		if post.Key&ingest.SourceIPKeyBit != 0 {
			dst = binary.AppendUvarint(dst, post.Key-lastIP)
			lastIP = post.Key
		}
	}
	return dst
}

func decodeDensePostings(in *projectInput, refs []densePostingRef, rows int) bool {
	var previous int64
	limit := int64(rows) * 8
	lastIP := ingest.SourceIPKeyBit
	for i := range refs {
		delta := in.signed()
		if in.bad || delta <= -limit || delta >= limit {
			return false
		}
		previous += delta
		if previous < 0 || previous >= limit {
			return false
		}
		ref := densePostingRef{row: int(previous >> 3), selector: uint8(previous & 7)}
		if ref.selector == ingest.SourceIPSelector {
			ref.key = lastIP + in.unsigned()
			if in.bad || ref.key < lastIP {
				return false
			}
			lastIP = ref.key
		} else if ref.selector > ingest.SourceIPSelector {
			return false
		}
		refs[i] = ref
	}
	return len(in.data) == 0
}

type projectionKeys struct {
	keys      [4]uint64
	ip        uint64
	count     uint8
	selective bool
}

func eventIPKey(event ingest.OCSFEvent) uint64 {
	if event.SourceIP == "" {
		return 0
	}
	return (ingest.OCSFFilter{EventFilter: ingest.EventFilter{ClassUID: event.ClassUID}, SourceIP: event.SourceIP}).IndexKey()
}

func eventProjectionKeys(event ingest.OCSFEvent, hash *[sha256.Size]byte) projectionKeys {
	keys := projectionKeys{ip: eventIPKey(event), selective: hasExactField(event.ClassUID)}
	for _, key := range event.PostingKeys(hash) {
		if !slices.Contains(keys.keys[:keys.count], key) {
			keys.keys[keys.count] = key
			keys.count++
		}
	}
	return keys
}

func (k projectionKeys) contains(key uint64) bool {
	if key&ingest.SourceIPKeyBit != 0 {
		return k.ip == key
	}
	return slices.Contains(k.keys[:k.count], key)
}
