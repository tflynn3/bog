package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"weak"

	"bog/internal/checkpoint"
	"bog/internal/ingest"
)

// Archive projections are disposable, but persisting all five sorted orders
// duplicates much of the projection data. Keep those orders as compressed
// pages for archives that fit the resident budget. Larger catalogs spill
// through the existing durable sidecar path. The same posting reader consumes
// either representation, including its usual work accounting.
const (
	archivePostingLimit       = 12 << 20
	archiveProjectionMinBlock = 512 << 10
	archivePostingShift       = 24
)

type archivePostingData struct {
	data []byte
	stat os.FileInfo
}

type archivePostingLease struct {
	id      uint64
	bytes   int64
	mapping []byte
}

var (
	archivePostingIDs     atomic.Uint64
	archivePostingBytes   atomic.Int64
	archivePostingSources sync.Map // uint64 -> weak.Pointer[archivePostingData]
)

func reserveArchivePostings(size int64) bool {
	for used := archivePostingBytes.Load(); ; used = archivePostingBytes.Load() {
		if size > archivePostingLimit-used {
			return false
		}
		if archivePostingBytes.CompareAndSwap(used, used+size) {
			return true
		}
	}
}

func retainArchivePostings(id uint64, buf []byte, stat os.FileInfo, size int64, directories ...[]projectedPage) *archivePostingData {
	data := &archivePostingData{data: buf, stat: stat}
	archivePostingSources.Store(id, weak.Make(data))
	for _, pages := range directories {
		for i := range pages {
			pages[i].offset = ^int64(id<<archivePostingShift | uint64(pages[i].offset))
		}
	}
	// The segment keeps data alive across generation copies. The registry
	// resolves locators without extending the lifetime beyond those pins.
	runtime.AddCleanup(data, releaseArchivePostings, archivePostingLease{id, size, buf})
	return data
}

func releaseArchivePostings(lease archivePostingLease) {
	archivePostingSources.Delete(lease.id)
	if err := syscall.Munmap(lease.mapping); err != nil {
		log.Printf("release archive posting pages: %v", err)
		return // Keep charging memory whose release could not be confirmed.
	}
	archivePostingBytes.Add(-lease.bytes)
}

func readArchivePosting(f *os.File, dst []byte, loc int64) error {
	pos := uint64(^loc)
	source, ok := archivePostingSources.Load(pos >> archivePostingShift)
	if !ok {
		return corrupt(f.Name(), "missing resident archive postings")
	}
	data := source.(weak.Pointer[archivePostingData]).Value()
	at := int(pos & (1<<archivePostingShift - 1))
	if data == nil || at > len(data.data) || len(dst) > len(data.data)-at {
		return corrupt(f.Name(), "invalid archive posting locator")
	}
	stat, err := f.Stat()
	if err != nil {
		return err
	}
	if !sameSegment(stat, data.stat) {
		return corrupt(f.Name(), "archive projection changed after acquisition")
	}
	copy(dst, data.data[at:])
	runtime.KeepAlive(data)
	return nil
}

func (b *segmentIndexBuilder) prepareGenerationSegment(ctx context.Context, s *segment, meta checkpoint.Segment, data []byte, searchBudget int) error {
	if !b.archiveIndexes || !b.events || b.eventDir != nil || b.cache != nil || s.archiveRows < denseEventRows || meta.DecodedSize < archiveProjectionMinBlock ||
		archivePostingBytes.Load() >= archivePostingLimit {
		return b.prepare(ctx, s, meta, data, true, searchBudget)
	}
	if err := s.openVerifiedBlock(b.dir, meta, data); err != nil {
		return err
	}
	if !s.block.ArchivePacked() {
		return b.prepareVerified(ctx, s, data, true, searchBudget)
	}
	rawIndex, err := b.prepareRawIndex(s, &searchBudget)
	if err != nil {
		return segmentError(s.name, err)
	}
	// A conventional sidecar may already be present after restart. Reuse
	// it even when only a few raw rows map to events.
	valid, err := b.loadDerived(ctx, s, b.dir)
	if err != nil {
		return segmentError(s.name, err)
	}
	if err := b.index(ctx, s, data, !valid, searchBudget, rawIndex); err != nil {
		return err
	}
	if !valid {
		resident, err := b.prepareArchivePostings(ctx, s)
		if err != nil {
			return segmentError(s.name, err)
		}
		if !resident {
			if err := b.writeDerived(ctx, s, b.dir); err != nil {
				return segmentError(s.name, err)
			}
		}
	}
	if s.cold && s.events.projection.stat != nil && s.archivePostings == nil {
		if err := s.events.projection.persistDirectory(ctx, s, b.budget); err != nil && !b.maySkipIndex(err) {
			return segmentError(s.name, err)
		}
	}
	return b.finishRawIndex(ctx, s, rawIndex)
}

func (b *segmentIndexBuilder) prepareArchivePostings(ctx context.Context, s *segment) (_ bool, err error) {
	if b.largeKey || len(b.projections) < denseEventRows {
		return false, nil
	}
	ingest.SortPostings(b.postings)
	var encoded bytes.Buffer
	var plain []byte
	pages := make([]projectedPage, 0, (len(b.postings)+postingPageRows-1)/postingPageRows)
	for first := 0; first < len(b.postings); first += postingPageRows {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		posts := b.postings[first:min(len(b.postings), first+postingPageRows)]
		plain = encodeDensePostings(plain[:0], posts)
		start := encoded.Len()
		if err := b.codec.write(&encoded, plain, len(posts), false); err != nil {
			return false, err
		}
		header := encoded.Bytes()[start : start+projectedPageHeader]
		last := posts[len(posts)-1]
		pages = append(pages, projectedPage{
			offset:  int64(start + projectedPageHeader),
			encoded: int(binary.LittleEndian.Uint32(header[:4])),
			size:    len(plain), first: first, count: len(posts),
			firstKey: posts[0].Key, lastPosting: projectedPosting{last.Key, int(last.Check >> 3)},
		})
	}
	exactPages, err := b.appendArchiveExactPages(ctx, &encoded, plain[:0])
	if err != nil {
		return false, err
	}
	p, projection, err := b.encodeArchiveProjection(ctx, s)
	if err != nil {
		return false, err
	}
	// Include the page directories and retained text locators in the budget.
	const pageBytes = 96
	const textBytes = 16
	pageSize := os.Getpagesize()
	mappingBytes := (encoded.Len() + pageSize - 1) / pageSize * pageSize
	size := int64(mappingBytes) + int64(cap(pages)+cap(exactPages)+cap(p.pages))*pageBytes + int64(cap(p.texts))*textBytes
	if encoded.Len() >= 1<<archivePostingShift || !reserveArchivePostings(size) {
		return false, nil
	}
	registered := false
	var data []byte
	defer func() {
		if registered {
			return
		}
		if data != nil {
			if unmapErr := syscall.Munmap(data); unmapErr != nil {
				err = errors.Join(err, unmapErr)
				return
			}
		}
		archivePostingBytes.Add(-size)
	}()
	id := archivePostingIDs.Add(1)
	if id >= 1<<(63-archivePostingShift) {
		return false, nil
	}
	// Compressed, immutable bytes occupy a bounded anonymous mapping.
	// They need no Go heap space while foreground WAL requests decode rows.
	data, err = syscall.Mmap(-1, 0, encoded.Len(), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.ENOSYS) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	copy(data, encoded.Bytes())
	p.stat, err = b.installArchiveProjection(ctx, p.name, projection)
	if err != nil {
		return false, err
	}
	s.archivePostings = retainArchivePostings(id, data, p.stat, size, pages, exactPages)
	registered = true
	p.dense, p.postings, p.postPage, p.exactPages = true, len(b.postings), pages, exactPages
	s.events = segmentEvents{count: p.postings, projection: p}
	return true, nil
}

// Exact-field lookups use the same range records as disk-backed projections.
// Each key covers its entire posting run, including any colliding keys.
func (b *segmentIndexBuilder) appendArchiveExactPages(ctx context.Context, encoded *bytes.Buffer, plain []byte) ([]projectedPage, error) {
	var pages []projectedPage
	var previous projectedKeyRange
	var firstKey uint64
	count := 0
	flush := func() error {
		start := encoded.Len()
		if err := b.codec.write(encoded, plain, count, false); err != nil {
			return err
		}
		header := encoded.Bytes()[start : start+projectedPageHeader]
		pages = append(pages, projectedPage{
			offset: int64(start + projectedPageHeader), encoded: int(binary.LittleEndian.Uint32(header[:4])),
			size: len(plain), count: count, firstKey: firstKey, lastPosting: projectedPosting{key: previous.key},
		})
		plain, count, previous = plain[:0], 0, projectedKeyRange{}
		return nil
	}
	for start := 0; start < len(b.postings); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := b.postings[start].Key
		end, exact := start, false
		for end < len(b.postings) && b.postings[end].Key == key {
			post := b.postings[end]
			if !exact && post.Check&7 <= 1 {
				exact = hasExactField(b.projections[post.Check>>3].event.ClassUID)
			}
			end++
		}
		if exact {
			if count == 0 {
				firstKey = key
			}
			next := projectedKeyRange{key, start, end - start}
			plain, previous = appendKeyRange(plain, next, previous), next
			count++
			if count == postingPageRows {
				if err := flush(); err != nil {
					return nil, err
				}
			}
		}
		start = end
	}
	if count != 0 {
		if err := flush(); err != nil {
			return nil, err
		}
	}
	return pages, nil
}

const archiveProjectionMagic = "BOGAPJ01"

// Store the exact typed rows in columnar pages. The posting permutations are
// rebuilt from the same verified row walk during both sealing and recovery.
// A projection-only file uses its own name so a disk-backed fallback can
// coexist with resident postings held by an older pinned generation.
func (b *segmentIndexBuilder) encodeArchiveProjection(ctx context.Context, s *segment) (projectedIndex, []byte, error) {
	name := s.name + projectedSuffix
	p := projectedIndex{dir: b.dir, name: name, rows: len(b.projections)}
	ids, texts, textBytes, err := projectedTexts(ctx, b.projections)
	if err != nil {
		return p, nil, err
	}
	if textBytes > projectedTextLimit {
		return p, nil, corrupt(name, "large projection fields exceed table limit")
	}
	header := s.projectedHeader(archiveProjectionMagic, b.projector.MappingIdentity(), p.rows, 0, textBytes)
	prefix := append([]byte(nil), header[:]...)
	for _, text := range texts {
		if err := ctx.Err(); err != nil {
			return p, nil, err
		}
		prefix = binary.LittleEndian.AppendUint32(prefix, uint32(len(text)))
		p.texts = append(p.texts, projectedText{offset: int64(len(prefix)), size: len(text)})
		prefix = append(prefix, text...)
	}
	encoded := bytes.NewBuffer(prefix)
	var plain, record []byte
	var state projectionState
	first := 0
	for i, row := range b.projections {
		if err := ctx.Err(); err != nil {
			return p, nil, err
		}
		next := state
		record = next.append(record[:0], row, ids)
		if i > first && (i-first == projectedPageRows || len(plain)+len(record) > projectedPageBytes) {
			if err := b.appendArchiveProjectionPage(&p, encoded, plain, first, i); err != nil {
				return p, nil, err
			}
			first, plain, next = i, plain[:0], projectionState{}
			record = next.append(record[:0], row, ids)
		}
		plain = append(plain, record...)
		state = next
		event := row.event
		p.maxRecordBytes = max(p.maxRecordBytes, len(event.ActorUID)+len(event.CommandLine)+len(event.UserUID)+len(event.User)+len(event.Method)+len(event.Path)+len(event.SourceIP))
	}
	if err := b.appendArchiveProjectionPage(&p, encoded, plain, first, p.rows); err != nil {
		return p, nil, err
	}
	return p, encoded.Bytes(), nil
}

func (b *segmentIndexBuilder) installArchiveProjection(ctx context.Context, name string, projection []byte) (os.FileInfo, error) {
	stat, err := verifyArchiveProjection(ctx, b.dir, name, projection)
	if err != nil || stat != nil {
		return stat, err
	}
	stage := strings.TrimSuffix(name, projectedSuffix) + projectedStageSuffix
	err = publishIndex(ctx, b.dir, name, stage, b.budget, func(w io.Writer) error {
		return writeProjectionBytes(w, projection)
	})
	if err != nil {
		return nil, err
	}
	stat, err = verifyArchiveProjection(ctx, b.dir, name, projection)
	if err == nil && stat == nil {
		err = corrupt(name, "new archive projection failed validation")
	}
	return stat, err
}

func (b *segmentIndexBuilder) appendArchiveProjectionPage(p *projectedIndex, out *bytes.Buffer, plain []byte, first, end int) error {
	start := out.Len()
	if err := b.codec.write(out, plain, end-first, true); err != nil {
		return err
	}
	header := out.Bytes()[start : start+projectedPageHeader]
	encoded := binary.LittleEndian.Uint32(header[:4])
	p.pages = append(p.pages, projectedPage{
		offset: int64(start + projectedPageHeader), encoded: int(encoded &^ projectedColumnFlag),
		columnar: encoded&projectedColumnFlag != 0, size: int(binary.LittleEndian.Uint32(header[4:8])),
		first: first, count: end - first, lastTime: b.projections[end-1].key.Time,
	})
	return nil
}

func verifyArchiveProjection(ctx context.Context, dir *os.File, name string, expected []byte) (_ os.FileInfo, err error) {
	f, stat, err := openRegular(dir, name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if stat.Size() != int64(len(expected)+sha256.Size) {
		return nil, nil
	}
	var digest [sha256.Size]byte
	if err := readExactAt(f, digest[:], int64(len(expected))); err != nil {
		return nil, err
	}
	if digest != sha256.Sum256(expected) {
		return nil, nil
	}
	var buf [16 << 10]byte
	for offset := 0; offset < len(expected); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk := buf[:min(len(buf), len(expected)-offset)]
		if err := readExactAt(f, chunk, int64(offset)); err != nil {
			return nil, err
		}
		if !bytes.Equal(chunk, expected[offset:offset+len(chunk)]) {
			return nil, nil
		}
		offset += len(chunk)
	}
	return stat, nil
}
