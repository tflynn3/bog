package history

import (
	"context"
	"encoding/binary"
	"io"
	"math/bits"
	"sort"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// A range names consecutive posting references in key order. The references
// themselves still name chronological projection ordinals. Each page restarts
// the key and range deltas and can be read independently of projection pages.
type projectedKeyRange struct {
	key          uint64
	first, count int
}

func appendKeyRange(dst []byte, r, prev projectedKeyRange) []byte {
	dst = binary.AppendUvarint(dst, r.key-prev.key)
	dst = binary.AppendUvarint(dst, uint64(r.first-prev.first-prev.count))
	return binary.AppendUvarint(dst, uint64(r.count))
}

func readKeyRange(in *projectInput, prev projectedKeyRange, posts int) (projectedKeyRange, bool) {
	key := prev.key + in.unsigned()
	gap, count := in.unsigned(), in.unsigned()
	base := prev.first + prev.count
	if in.bad || key < prev.key || gap > uint64(posts-base) || count == 0 || count > uint64(posts-base)-gap {
		return projectedKeyRange{}, false
	}
	return projectedKeyRange{key, base + int(gap), int(count)}, true
}

func (b *segmentIndexBuilder) writeProjectedPostings(ctx context.Context, w io.Writer, plain []byte, posts []ingest.Posting, dense bool) error {
	for at := 0; at < len(posts); at += postingPageRows {
		if err := ctx.Err(); err != nil {
			return err
		}
		page := posts[at:min(at+postingPageRows, len(posts))]
		if dense {
			plain = encodeDensePostings(plain[:0], page)
		} else {
			plain = encodeProjectionPostings(plain[:0], page)
		}
		if err := b.codec.write(w, plain, len(page), false); err != nil {
			return err
		}
	}

	plain = plain[:0]
	var previous projectedKeyRange
	count := 0
	for start := 0; start < len(posts); {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := posts[start].Key
		stop, exact := start, false
		for stop < len(posts) && posts[stop].Key == key {
			p := posts[stop]
			// Include the class key as well as the text key. If the
			// hashes collide, the class posting already covers the row.
			if !exact && p.Check&7 <= 1 {
				exact = hasExactField(b.projections[p.Check>>3].event.ClassUID)
			}
			stop++
		}
		if exact {
			r := projectedKeyRange{key, start, stop - start}
			plain, previous = appendKeyRange(plain, r, previous), r
			count++
			if count == postingPageRows {
				if err := b.codec.write(w, plain, count, false); err != nil {
					return err
				}
				plain, count, previous = plain[:0], 0, projectedKeyRange{}
			}
		}
		start = stop
	}
	if count != 0 {
		return b.codec.write(w, plain, count, false)
	}
	return nil
}

func hasExactField(class int) bool {
	return class == ingest.Authentication || class == ingest.ProcessActivity
}

// Validate both sections together. Every reference must be unique and
// correspond to a key of its projection. Equality with the expected count
// then establishes completeness. Verify each stored range against that order.
func (p *projectedIndex) loadProjectedPostings(ctx context.Context, codec *projectionCodec, read func([]byte, int64) error,
	offset, end int64, keys []projectionKeys,
) (int64, error) {
	var refs [postingPageRows]densePostingRef
	var posts [postingPageRows]projectedPosting
	var previous projectedPosting
	var group projectedKeyRange
	exact := false
	ranges := codec.ranges[:0]
	for at := 0; at < p.postings; {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		count := min(postingPageRows, p.postings-at)
		page, err := readProjectionPage(read, offset, end, at, count, false)
		if err != nil {
			return 0, err
		}
		if page.count != count {
			return 0, errProjectionFrame
		}
		plain, err := codec.decode(read, page)
		if err != nil {
			return 0, err
		}
		in := projectInput{data: plain}
		if p.dense {
			if !decodeDensePostings(&in, refs[:count], p.rows) {
				return 0, errProjectionFrame
			}
			for i, ref := range refs[:count] {
				k := keys[ref.row]
				key := ref.key
				if ref.selector != ingest.SourceIPSelector {
					if ref.selector >= k.count {
						return 0, errProjectionFrame
					}
					key = k.keys[ref.selector]
				}
				posts[i] = projectedPosting{key, ref.row}
			}
		} else if !decodeProjectionPostings(&in, posts[:count], p.rows) {
			return 0, errProjectionFrame
		}
		for i, post := range posts[:count] {
			k := keys[post.row]
			if (at+i > 0 && !previous.less(post)) || !k.contains(post.key) {
				return 0, errProjectionFrame
			}
			if group.count == 0 || group.key != post.key {
				if exact {
					ranges = append(ranges, group)
				}
				group, exact = projectedKeyRange{key: post.key, first: at + i}, false
			}
			group.count++
			exact = exact || k.selective && (post.key == k.keys[0] || k.count > 1 && post.key == k.keys[1])
			previous = post
		}
		page.firstKey, page.lastPosting = posts[0].key, previous
		p.postPage = append(p.postPage, page)
		offset = page.offset + int64(page.encoded)
		at += count
	}
	if exact {
		ranges = append(ranges, group)
	}
	codec.ranges = ranges[:0]
	for len(ranges) > 0 {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		count := min(postingPageRows, len(ranges))
		page, err := readProjectionPage(read, offset, end, 0, count, false)
		if err != nil {
			return 0, err
		}
		if page.count != count {
			return 0, errProjectionFrame
		}
		plain, err := codec.decode(read, page)
		if err != nil {
			return 0, err
		}
		in := projectInput{data: plain}
		var prev projectedKeyRange
		for _, want := range ranges[:count] {
			got, ok := readKeyRange(&in, prev, p.postings)
			if !ok || got != want {
				return 0, errProjectionFrame
			}
			prev = got
		}
		if len(in.data) != 0 {
			return 0, errProjectionFrame
		}
		page.firstKey, page.lastPosting.key = ranges[0].key, prev.key
		p.exactPages = append(p.exactPages, page)
		offset = page.offset + int64(page.encoded)
		ranges = ranges[count:]
	}
	return offset, nil
}

func (p *projectedIndex) exactPage(key uint64, work *store.QueryWork) (projectedPage, bool, error) {
	pages := p.exactPages
	if err := work.Charge(1, uint64(bits.Len(uint(len(pages))))); err != nil {
		return projectedPage{}, false, err
	}
	i := sort.Search(len(pages), func(i int) bool { return pages[i].lastPosting.key >= key })
	if i == len(pages) || pages[i].firstKey > key {
		return projectedPage{}, false, nil
	}
	return pages[i], true, nil
}

func (p projectedPostings) exactRange(key uint64) (projectedKeyRange, error) {
	page, ok, err := p.index.exactPage(key, p.work)
	if err != nil || !ok {
		return projectedKeyRange{}, err
	}
	if err := chargeProjectionPage(p.work, page); err != nil {
		return projectedKeyRange{}, err
	}
	if err := p.work.Charge(uint64(page.count)); err != nil {
		return projectedKeyRange{}, err
	}
	s := p.scratch
	if s.rangeStat != p.index.stat || s.rangePage != page {
		s.rangeStat = nil
		data, err := s.posts.decodeFrame(p.index.readAt, page)
		if err != nil {
			return projectedKeyRange{}, err
		}
		in := projectInput{data: data}
		var prev projectedKeyRange
		for i := range page.count {
			next, ok := readKeyRange(&in, prev, p.index.postings)
			if !ok {
				return projectedKeyRange{}, errProjectionFrame
			}
			s.keyRanges[i], prev = next, next
		}
		s.rangeStat, s.rangePage = p.index.stat, page
	} else if err := p.index.checkCachedIdentity(); err != nil {
		return projectedKeyRange{}, err
	}
	ranges := s.keyRanges[:page.count]
	j := sort.Search(len(ranges), func(i int) bool { return ranges[i].key >= key })
	if j == len(ranges) || ranges[j].key != key {
		return projectedKeyRange{}, nil
	}
	return ranges[j], nil
}

// Prepare a run confined to the verified range. A long range still seeks to
// the projection page covering start, using only ordinals for comparisons.
func (p projectedPostings) restrictToRange(run *ingest.EventRun, r projectedKeyRange) {
	run.Count = r.count
	run.SeekKey = func(_ uint64, start time.Time, work *store.QueryWork) (int, error) {
		if r.count <= eventTimeCandidates {
			return 0, nil
		}
		row, err := p.firstRowAt(start, work)
		if err != nil {
			return 0, err
		}
		lo, hi := 0, r.count
		for lo < hi {
			if err := work.Charge(1); err != nil {
				return 0, err
			}
			mid := lo + (hi-lo)/2
			ref, err := p.referenceAt(r.first + mid)
			if err != nil {
				return 0, err
			}
			if ref.row < row {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, nil
	}
	read := func(i int) (ingest.Posting, error) {
		ref, err := p.referenceAt(r.first + i)
		if err != nil {
			return ingest.Posting{}, err
		}
		return p.resolvePosting(projectedPosting{r.key, ref.row}, true)
	}
	run.ReadPosting = read
	run.ReadCandidate = func(i int, key uint64, work *store.QueryWork) (ingest.Posting, error) {
		if err := work.Charge(1); err != nil {
			return ingest.Posting{}, err
		}
		if key != r.key {
			return ingest.Posting{Key: r.key}, nil
		}
		return read(i)
	}
	run.Project = p.projectExact
}
