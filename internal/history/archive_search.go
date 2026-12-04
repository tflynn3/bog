package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math/bits"
	"os"
	"syscall"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

const (
	rawIndexSuffix      = ".raw-index"
	rawIndexStageSuffix = ".raw-index.tmp"
	rawIndexMagic       = "BOGRAW01"
	rawIndexHeader      = len(rawIndexMagic) + sha256.Size
	rawIndexWindow      = 9
	rawIndexMaxBytes    = 32 << 10
	rawIndexMinBlock    = 64 << 10
	rawIndexMaxProbes   = 16
	rawIndexFactor      = 0x100000001b3
)

var rawIndexOutgoing = func() uint64 {
	power := uint64(1)
	for range rawIndexWindow {
		power *= rawIndexFactor
	}
	return power
}()

func rawIndexBytes(decoded int) int {
	// One bit per 16 decoded bytes, rounded up for a cheap mask.
	return min(rawIndexMaxBytes, 1<<bits.Len(uint((decoded-1)/128)))
}

func rawWindow[T string | []byte](line T) uint64 {
	var hash uint64
	for i := range rawIndexWindow {
		hash = hash*rawIndexFactor + uint64(line[i])
	}
	return hash
}

func rawWindowBit(hash uint64, n int) uint64 {
	// Mix the high-order window bytes into the low bits of the bitmap offset.
	hash ^= hash >> 33
	hash *= 0xff51afd7ed558ccd
	hash ^= hash >> 33
	return hash & uint64(n*8-1)
}

func addArchiveGrams(dst, line []byte) {
	if len(line) < rawIndexWindow {
		return
	}
	hash := rawWindow(line)
	set := func() {
		bit := rawWindowBit(hash, len(dst))
		dst[bit/8] |= byte(1 << (bit % 8))
	}
	set()
	for i, c := range line[rawIndexWindow:] {
		hash = hash*rawIndexFactor + uint64(c) - rawIndexOutgoing*uint64(line[i])
		set()
	}
}

func archiveGrams(literal string) (hashes [rawIndexMaxProbes]uint64, count int) {
	windows := len(literal) - rawIndexWindow + 1
	count = min(rawIndexMaxProbes, max(0, windows))
	for i := range count {
		start := i * (windows - 1) / max(1, count-1)
		hashes[i] = rawWindow(literal[start:])
	}
	return hashes, count
}

func (s *segment) loadRawIndex(dir *os.File, data []byte) (_ os.FileInfo, err error) {
	f, stat, err := openRegular(dir, s.name+rawIndexSuffix)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if stat.Size() != int64(len(data)) {
		return nil, nil
	}
	if err := readExactAt(f, data, 0); err != nil {
		return nil, err
	}
	body := data[:len(data)-sha256.Size]
	if string(body[:len(rawIndexMagic)]) != rawIndexMagic || !bytes.Equal(body[len(rawIndexMagic):rawIndexHeader], s.digest[:]) ||
		sha256.Sum256(body) != [32]byte(data[len(body):]) {
		return nil, nil
	}
	return stat, nil
}

func (s *segment) publishRawIndex(ctx context.Context, dir *os.File, budget *checkpoint.Budget, data []byte) error {
	copy(data, rawIndexMagic)
	copy(data[len(rawIndexMagic):], s.digest[:])
	if err := publishIndex(ctx, dir, s.name+rawIndexSuffix, s.name+rawIndexStageSuffix, budget, func(w io.Writer) error {
		return writeProjectionBytes(w, data[:len(data)-sha256.Size])
	}); err != nil {
		return err
	}
	stat, err := s.loadRawIndex(dir, data)
	if err == nil && stat == nil {
		return corrupt(s.name, "new raw index failed validation")
	}
	s.rawIndex = stat
	return err
}

// Raw indexes only disqualify blocks. Every positive remains an exact match
// against original bytes. Retain file identity, rather than a bitmap per block.
func (s *segment) rawIndexMayContain(dir *os.File, grams []uint64, work *store.QueryWork) (_ bool, err error) {
	if s.rawIndex == nil || len(grams) == 0 {
		return true, nil
	}
	if err := work.Charge(uint64(len(grams))); err != nil {
		return false, err
	}
	f, stat, err := openRegular(dir, s.name+rawIndexSuffix)
	if err != nil {
		return false, segmentError(s.name, err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if !sameSegment(stat, s.rawIndex) {
		return false, corrupt(s.name, "raw index changed after acquisition")
	}
	size := rawIndexBytes(s.block.Info.DecodedSize)
	var word [1]byte
	for _, hash := range grams {
		bit := rawWindowBit(hash, size)
		if err := readExactAt(f, word[:], int64(rawIndexHeader)+int64(bit/8)); err != nil {
			return false, segmentError(s.name, err)
		}
		if word[0]&byte(1<<(bit%8)) == 0 {
			return false, s.checkIdentity(dir)
		}
	}
	return true, nil
}

func (b *segmentIndexBuilder) prepareRawIndex(s *segment, searchBudget *int) ([]byte, error) {
	info := s.block.Info
	if !b.archiveIndexes || s.archiveRows == 0 || info.DecodedSize < rawIndexMinBlock {
		return nil, nil
	}
	// Warm v6 blocks can share the in-memory search budget. When a complete
	// set of raw pages cannot fit, use the same block bitmap as cold archives.
	if s.block.ArchivePacked() && b.requests && !s.cold && info.DecodedSize >= 512<<10 {
		pageBudget := rawPageBudgetFactor * *searchBudget
		if rawPageMinimumBytes(info.Rows) < pageBudget {
			return nil, nil
		}
		*searchBudget = 0
	}
	size := rawIndexBytes(info.DecodedSize)
	data := b.rawIndexScratch[:rawIndexHeader+size+sha256.Size]
	var err error
	s.rawIndex, err = s.loadRawIndex(b.dir, data)
	if err != nil || s.rawIndex != nil {
		return nil, err
	}
	clear(data)
	return data, nil
}

func (b *segmentIndexBuilder) finishRawIndex(ctx context.Context, s *segment, data []byte) error {
	if data == nil {
		return nil
	}
	err := s.publishRawIndex(ctx, b.dir, b.budget, data)
	if b.maySkipIndex(err) {
		// During startup the durable raw block is already selected. Keep
		// raw search available via its verified block if space is exhausted.
		return nil
	}
	return err
}

func (b *segmentIndexBuilder) maySkipIndex(err error) bool {
	return b.indexFallback && (errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EROFS))
}
