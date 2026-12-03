package history

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"os"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

const (
	projectionDirectorySuffix = ".event-directory"
	projectionDirectoryStage  = ".event-directory.tmp"
	projectionDirectoryMagic  = "BOGEVD01"
	projectionDirectoryHeader = len(projectionDirectoryMagic) + 2*sha256.Size
	projectedPageEntryBytes   = 56
	projectedTextEntryBytes   = 12
)

type projectionDirectory struct {
	name                   string
	stat                   os.FileInfo
	pages, postings, texts int
}

var projectionDirectoryOrder = binary.LittleEndian

// The fully verified projection loader supplies the exact page and text
// locators. Keep dense archive catalogs from retaining all of those tables
// on the heap. The directory is derived and bound to the source bytes.
func (p *projectedIndex) persistDirectory(ctx context.Context, s *segment, budget *checkpoint.Budget) error {
	var sourceDigest [32]byte
	if err := p.readAt(sourceDigest[:], p.stat.Size()-sha256.Size); err != nil {
		return err
	}
	d := projectionDirectory{
		name: s.name + projectionDirectorySuffix, pages: len(p.pages),
		postings: len(p.postPage), texts: len(p.texts),
	}
	write := func(w io.Writer) error {
		out := bufio.NewWriterSize(w, 16<<10)
		var header [projectionDirectoryHeader]byte
		copy(header[:], projectionDirectoryMagic)
		copy(header[len(projectionDirectoryMagic):], s.digest[:])
		copy(header[len(projectionDirectoryMagic)+sha256.Size:], sourceDigest[:])
		if err := writeProjectionBytes(out, header[:]); err != nil {
			return err
		}
		for _, pages := range [][]projectedPage{p.pages, p.postPage} {
			for _, page := range pages {
				if err := ctx.Err(); err != nil {
					return err
				}
				b := encodeProjectedPage(page)
				if err := writeProjectionBytes(out, b[:]); err != nil {
					return err
				}
			}
		}
		for _, t := range p.texts {
			if err := ctx.Err(); err != nil {
				return err
			}
			var b [projectedTextEntryBytes]byte
			projectionDirectoryOrder.PutUint64(b[:8], uint64(t.offset))
			projectionDirectoryOrder.PutUint32(b[8:], uint32(t.size))
			if err := writeProjectionBytes(out, b[:]); err != nil {
				return err
			}
		}
		return out.Flush()
	}
	h := sha256.New()
	if err := write(h); err != nil {
		return err
	}
	want := [32]byte(h.Sum(nil))
	stat, err := d.verify(ctx, p.dir, want)
	if err != nil {
		return err
	}
	if stat == nil {
		if err := publishIndex(ctx, p.dir, d.name, s.name+projectionDirectoryStage, budget, write); err != nil {
			return err
		}
		stat, err = d.verify(ctx, p.dir, want)
		if err != nil {
			return err
		}
		if stat == nil {
			return corrupt(d.name, "new event directory failed validation")
		}
	}
	d.stat = stat
	p.directory = &d
	p.pages, p.postPage, p.texts = nil, nil, nil
	return nil
}

func (d projectionDirectory) verify(ctx context.Context, dir *os.File, want [32]byte) (_ os.FileInfo, err error) {
	f, stat, err := openRegular(dir, d.name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	size := int64(projectionDirectoryHeader + (d.pages+d.postings)*projectedPageEntryBytes + d.texts*projectedTextEntryBytes)
	if stat.Size() != size+sha256.Size {
		return nil, nil
	}
	h := sha256.New()
	var buf [16 << 10]byte
	for at := int64(0); at < size; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b := buf[:min(int64(len(buf)), size-at)]
		if err := readExactAt(f, b, at); err != nil {
			return nil, err
		}
		_, _ = h.Write(b)
		at += int64(len(b))
	}
	var trailer [sha256.Size]byte
	if err := readExactAt(f, trailer[:], size); err != nil {
		return nil, err
	}
	if trailer != want || [sha256.Size]byte(h.Sum(nil)) != want {
		return nil, nil
	}
	return stat, nil
}

func encodeProjectedPage(p projectedPage) [projectedPageEntryBytes]byte {
	var b [projectedPageEntryBytes]byte
	order := projectionDirectoryOrder
	order.PutUint64(b[:8], uint64(p.offset))
	encoded := uint32(p.encoded)
	if p.columnar {
		encoded |= projectedColumnFlag
	}
	order.PutUint32(b[8:12], encoded)
	order.PutUint32(b[12:16], uint32(p.size))
	order.PutUint32(b[16:20], uint32(p.first))
	order.PutUint32(b[20:24], uint32(p.count))
	order.PutUint64(b[24:32], uint64(p.lastTime.Unix()))
	order.PutUint32(b[32:36], uint32(p.lastTime.Nanosecond()))
	order.PutUint32(b[36:40], uint32(p.lastPosting.row))
	order.PutUint64(b[40:48], p.firstKey)
	order.PutUint64(b[48:56], p.lastPosting.key)
	return b
}

func (p *projectedIndex) directoryRead(dst []byte, offset int64, work *store.QueryWork) (err error) {
	if err := work.Charge(1); err != nil {
		return err
	}
	d := p.directory
	f, stat, err := openRegular(p.dir, d.name)
	if err != nil {
		return segmentError(d.name, err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if !sameSegment(d.stat, stat) {
		return corrupt(d.name, "event directory changed after acquisition")
	}
	return readExactAt(f, dst, offset)
}

func (p *projectedIndex) pageCount(postings bool) int {
	if d := p.directory; d != nil {
		if postings {
			return d.postings
		}
		return d.pages
	}
	if postings {
		return len(p.postPage)
	}
	return len(p.pages)
}

func (p *projectedIndex) pageAt(index int, postings bool, work *store.QueryWork) (projectedPage, error) {
	if p.directory == nil {
		if postings {
			return p.postPage[index], nil
		}
		return p.pages[index], nil
	}
	if postings {
		index += p.directory.pages
	}
	var b [projectedPageEntryBytes]byte
	if err := p.directoryRead(b[:], int64(projectionDirectoryHeader+index*len(b)), work); err != nil {
		return projectedPage{}, err
	}
	return decodeProjectedPage(b[:]), nil
}

func decodeProjectedPage(b []byte) projectedPage {
	order := projectionDirectoryOrder
	encoded := order.Uint32(b[8:12])
	return projectedPage{
		offset: int64(order.Uint64(b[:8])), encoded: int(encoded &^ projectedColumnFlag),
		columnar: encoded&projectedColumnFlag != 0, size: int(order.Uint32(b[12:16])),
		first: int(order.Uint32(b[16:20])), count: int(order.Uint32(b[20:24])),
		lastTime: time.Unix(int64(order.Uint64(b[24:32])), int64(order.Uint32(b[32:36]))).UTC(),
		firstKey: order.Uint64(b[40:48]), lastPosting: projectedPosting{
			key: order.Uint64(b[48:56]), row: int(order.Uint32(b[36:40])),
		},
	}
}

func (p *projectedIndex) findPage(postings bool, work *store.QueryWork, before func(projectedPage) bool) (int, error) {
	return findProjectedPage(p.pageCount(postings), postings, work, p.pageAt, before)
}

func findProjectedPage(hi int, postings bool, work *store.QueryWork,
	read func(int, bool, *store.QueryWork) (projectedPage, error), before func(projectedPage) bool,
) (int, error) {
	if err := work.Charge(uint64(bits.Len(uint(hi)))); err != nil {
		return 0, err
	}
	lo := 0
	for lo < hi {
		mid := lo + (hi-lo)/2
		page, err := read(mid, postings, work)
		if err != nil {
			return 0, err
		}
		if before(page) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

// Read nearby directory entries together on a bounded class scan. Keep
// separate windows for projection and posting pages, which are interleaved
// by the scan but stored in disjoint regions of the directory.
const projectionDirectoryWindowPages = 32

type projectionDirectoryWindow struct {
	index        *projectedIndex
	first, count int
	data         [projectionDirectoryWindowPages * projectedPageEntryBytes]byte
}

func (w *projectionDirectoryWindow) pageAt(p *projectedIndex, at int, postings bool, work *store.QueryWork) (projectedPage, error) {
	if w.index != p || at < w.first || at >= w.first+w.count {
		w.index = nil
		first := at / projectionDirectoryWindowPages * projectionDirectoryWindowPages
		count := min(projectionDirectoryWindowPages, p.pageCount(postings)-first)
		n := count * projectedPageEntryBytes
		if err := work.Charge(uint64(n+15) / 16); err != nil {
			return projectedPage{}, err
		}
		base := first
		if postings {
			base += p.directory.pages
		}
		if err := p.directoryRead(w.data[:n], int64(projectionDirectoryHeader+base*projectedPageEntryBytes), work); err != nil {
			return projectedPage{}, err
		}
		w.index, w.first, w.count = p, first, count
	}
	i := (at - w.first) * projectedPageEntryBytes
	return decodeProjectedPage(w.data[i : i+projectedPageEntryBytes]), nil
}

func (p *projectedIndex) textCount() int {
	if d := p.directory; d != nil {
		return d.texts
	}
	return len(p.texts)
}

func (p *projectedIndex) textAt(index int, work *store.QueryWork) (projectedText, error) {
	if p.directory == nil {
		return p.texts[index], nil
	}
	d := p.directory
	offset := projectionDirectoryHeader + (d.pages+d.postings)*projectedPageEntryBytes + index*projectedTextEntryBytes
	var b [projectedTextEntryBytes]byte
	if err := p.directoryRead(b[:], int64(offset), work); err != nil {
		return projectedText{}, err
	}
	return projectedText{offset: int64(projectionDirectoryOrder.Uint64(b[:8])), size: int(projectionDirectoryOrder.Uint32(b[8:]))}, nil
}
