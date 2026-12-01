package history

import (
	"encoding/binary"
	"io"
	"math/bits"
	"sort"

	"bog/internal/ingest"
	"bog/internal/store"
)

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
		dst = binary.AppendVarint(dst, int64(post.Check)-int64(prev.Check))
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

// compactPostings presents the established EventRun view. All runs in a
// serial event scan share one page of references and one page of locators.
type compactPostingScratch struct {
	index, dataIndex *projectedIndex
	page, dataPage   projectedPage
	codec            projectionCodec
	rows             [postingPageRows]projectedPosting
	locators         [projectedPageRows]ingest.Posting
}

type compactPostings struct {
	index   *projectedIndex
	segment *segment
	scratch *compactPostingScratch
	work    *store.QueryWork
	next    uint64
}

func (p compactPostings) ReadAt(dst []byte, offset int64) (int, error) {
	if offset < 0 || offset%ingest.PostingSize != 0 || offset/ingest.PostingSize >= int64(p.index.postings) ||
		len(dst) != ingest.PostingSize {
		return 0, io.ErrUnexpectedEOF
	}
	row := int(offset / ingest.PostingSize)
	page := p.index.postPage[row/postingPageRows]
	s := p.scratch
	if s.index != p.index || s.page != page {
		if err := chargeProjectionPage(p.work, page); err != nil {
			return 0, err
		}
		s.index = nil
		plain, err := s.codec.decode(p.index.readAt, page)
		if err != nil {
			return 0, err
		}
		if !decodeProjectionPostings(&projectInput{data: plain}, s.rows[:page.count], p.index.rows) {
			return 0, corrupt(p.index.name, "invalid posting page")
		}
		s.index, s.page = p.index, page
	}
	ref := s.rows[row-page.first]
	if s.dataIndex != p.index || ref.row < s.dataPage.first || ref.row >= s.dataPage.first+s.dataPage.count {
		if err := p.loadLocators(ref.row); err != nil {
			return 0, err
		}
	}
	post := s.locators[ref.row-s.dataPage.first]
	post.Key = ref.key
	post.Encode(dst)
	return len(dst), nil
}

func (p compactPostings) loadLocators(row int) error {
	pages := p.index.pages
	if err := p.work.Charge(uint64(bits.Len(uint(len(pages))))); err != nil {
		return err
	}
	i := sort.Search(len(pages), func(i int) bool { return row < pages[i].first+pages[i].count })
	if i == len(pages) {
		return corrupt(p.index.name, "invalid projection reference")
	}
	page := pages[i]
	if err := chargeProjectionPage(p.work, page); err != nil {
		return err
	}
	if err := p.work.Charge(uint64(page.count)); err != nil {
		return err
	}
	s := p.scratch
	s.dataIndex = nil
	plain, err := s.codec.decode(p.index.readAt, page)
	if err != nil {
		return err
	}
	in := projectInput{data: plain, skipText: true, texts: p.index.texts}
	var state projectionState
	for i := range s.locators[:page.count] {
		row, err := state.decode(&in, p.segment, p.next)
		if err != nil {
			return err
		}
		offset, skip := row.at.Coordinates()
		s.locators[i] = ingest.Posting{
			Seconds: row.key.Time.Unix(), Nanos: uint32(row.key.Time.Nanosecond()), Ordinal: row.key.Ordinal,
			Offset: offset, Aux: skip,
		}
	}
	s.dataIndex, s.dataPage = p.index, page
	return nil
}
