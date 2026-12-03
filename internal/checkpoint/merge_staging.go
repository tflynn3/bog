package checkpoint

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
)

// The packer addresses staged blocks by stable slots. It may read and replace
// an eligible slot while building the manifest. The attempt owns file names,
// byte charges, and the final set of files recorded in the publication intent.
type stagedBlock struct {
	ownedSegment
	chargeIndex int // Index in the attempt's ledger, or -1 without a budget.
	rewritten   bool
	decodedSize int64
	archiveRows uint32
}

func (s stagedBlock) segment() Segment {
	return Segment{Name: s.Name, Size: s.Size, SHA256: s.SHA256, DecodedSize: s.decodedSize, ArchiveRows: s.archiveRows}
}

func (s stagedBlock) reusableRoom() int {
	if s.rewritten {
		return 0
	}
	return MaxBlockSize - int(s.segment().rawSize())
}

func (a *publicationAttempt) ownedFiles() []ownedSegment {
	// Keep the empty intent's v1 encoding.
	if len(a.files) == 0 && a.manifest == nil {
		return nil
	}
	files := make([]ownedSegment, len(a.files))
	for i, s := range a.files {
		files[i] = s.ownedSegment
	}
	if a.manifest != nil {
		files = append(files, *a.manifest)
	}
	return files
}

func (a *publicationAttempt) writeNew(name string, b []byte) error {
	if err := a.pub.stage.reserve(a.ctx, len(b)); err != nil {
		return err
	}
	return a.pub.writeNew(name, b)
}

func (a *publicationAttempt) stageBlock(rows []BlockRow) error {
	return a.stagePlannedBlock(rows, nil)
}

func (a *publicationAttempt) stagePlannedBlock(rows []BlockRow, packing *archiveBlockPacking) error {
	if len(a.files) >= MaxSegments {
		return fmt.Errorf("%w: too many staged segments", ErrIntegrity)
	}
	file, err := a.writeBlock(rows, false, packing)
	if err != nil {
		return err
	}
	a.files = append(a.files, file)
	return nil
}

func (a *publicationAttempt) replaceBlock(slot int, rows []BlockRow) error {
	if slot < 0 || slot >= len(a.files) {
		return fmt.Errorf("%w: invalid staged segment slot %d", ErrIntegrity, slot)
	}
	old := a.files[slot]
	if old.reusableRoom() == 0 {
		return fmt.Errorf("%w: staged segment cannot be reused", ErrIntegrity)
	}
	if err := a.finishStagedFiles(true); err != nil {
		return err
	}
	// Until retirement is durable, both reservations belong to the attempt.
	// An error aborts the build before intent; cleanup can discard either
	// name without consulting a slot table or replaying the replacement.
	file, err := a.writeBlock(rows, true, nil)
	if err != nil {
		return err
	}
	if err := a.retireStagedBlock(old); err != nil {
		return err
	}
	file.rewritten = true
	if old.chargeIndex >= 0 {
		// The successor was the most recent reservation. Move it into
		// the retired slot in the cleanup ledger before releasing the old
		// reservation, so settlement visits only outstanding charges.
		charges := a.pub.stage.charges
		retired := charges[old.chargeIndex]
		charges[old.chargeIndex] = charges[file.chargeIndex]
		charges[file.chargeIndex] = nil
		a.pub.stage.charges = charges[:file.chargeIndex]
		file.chargeIndex = old.chargeIndex
		retired.Release()
	}
	a.files[slot] = file
	return nil
}

func (a *publicationAttempt) writeBlock(rows []BlockRow, replacing bool, packing *archiveBlockPacking) (stagedBlock, error) {
	size, lo, hi, err := blockBounds(rows)
	if err != nil {
		return stagedBlock{}, err
	}
	var data []byte
	if a.pub.packed {
		version := uint32(groupedBlockVersion)
		if a.pub.archivePacking {
			version = archiveBlockVersion
		}
		if packing == nil {
			data, err = a.packed.encodeVersion(a.ctx, rows, size, lo, hi, version)
		} else {
			data, err = a.packed.encodePlannedVersion(a.ctx, rows, size, lo, hi, version, packing.dictionary, &packing.plan)
		}
		if err != nil {
			return stagedBlock{}, err
		}
	}
	var encoder dictionaryEncoder
	var compressed int
	if data == nil && a.pub.dictionary {
		compressed, err = encoder.measure(a.ctx, rows, size)
		if err != nil {
			return stagedBlock{}, err
		}
	}
	encodedSize := size
	if data != nil {
		encodedSize = len(data)
	} else if compressed != 0 {
		encodedSize = compressed
	}
	charge, err := a.reserveBlock(encodedSize)
	if err != nil {
		return stagedBlock{}, err
	}
	var decodedSize int64
	if data != nil {
		decodedSize = int64(size)
	} else if compressed != 0 {
		data = make([]byte, encodedSize)
		if err := encoder.write(a.ctx, rows, size, lo, hi, data); err != nil {
			return stagedBlock{}, err
		}
		decodedSize = int64(size)
	} else {
		data = encodeRawBlock(rows, size, lo, hi)
	}
	name, err := randomName(segmentPrefix)
	if err != nil {
		return stagedBlock{}, err
	}
	file, err := a.writeSegment(name, data, digest(data), charge, replacing)
	file.decodedSize = decodedSize
	return file, err
}

func (a *publicationAttempt) reserveBlock(size int) (int, error) {
	account := a.pub.stage
	if account == nil {
		return -1, a.ctx.Err()
	}
	charge, err := account.budget.Reserve(a.ctx, StagingBytes, uint64(size))
	if err != nil {
		return -1, err
	}
	// The account also covers partial writes and failed replacements.
	account.charges = append(account.charges, charge)
	return len(account.charges) - 1, nil
}

func (a *publicationAttempt) stageSegment(name string, b []byte, sum string) error {
	if len(a.files) >= MaxSegments {
		return fmt.Errorf("%w: too many staged segments", ErrIntegrity)
	}
	charge, err := a.reserveBlock(len(b))
	if err != nil {
		return err
	}
	file, err := a.writeSegment(name, b, sum, charge, false)
	if err != nil {
		return err
	}
	a.files = append(a.files, file)
	return nil
}

func (a *publicationAttempt) readOriginal(s Segment, ordinalLimit uint64) ([]BlockRow, error) {
	return a.readBlock(a.pub.dir, s, 0, ordinalLimit)
}

func (a *publicationAttempt) readStaged(slot int, ordinalLimit uint64) (_ []BlockRow, err error) {
	s := a.files[slot]
	dir, err := openStaging(a.pub.dir)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	return a.readBlock(dir, s.segment(), s.Inode, ordinalLimit)
}

func (a *publicationAttempt) readBlock(dir *os.File, s Segment, inode, ordinalLimit uint64) ([]BlockRow, error) {
	if err := a.ctx.Err(); err != nil {
		return nil, err
	}
	if !s.validateSizes() {
		return nil, fmt.Errorf("%w: invalid merge input size for %s", ErrIntegrity, s.Name)
	}
	size := int(s.Size)
	if cap(a.scratch) < size {
		a.scratch = make([]byte, size)
	}
	rows, err := readMergeBlock(dir, s, inode, ordinalLimit, a.scratch[:size])
	if err != nil {
		return nil, fmt.Errorf("%w: merge input %s: %w", ErrIntegrity, s.Name, err)
	}
	return rows, nil
}

func readMergeBlock(dir *os.File, s Segment, inode, ordinalLimit uint64, data []byte) (rows []BlockRow, err error) {
	f, err := openPublicationFile(dir, s.Name)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != s.Size || (inode != 0 && info.Sys().(*syscall.Stat_t).Ino != inode) {
		return nil, errors.New("segment identity or size changed")
	}
	if _, err := io.ReadFull(f, data); err != nil {
		return nil, err
	}
	if digest(data) != s.SHA256 {
		return nil, errors.New("segment checksum changed")
	}
	block, err := OpenBlock(data)
	if err != nil {
		return nil, err
	}
	if err := s.CheckBlock(block.Info); err != nil {
		return nil, err
	}
	rows, err = block.decodeRows(data)
	if err != nil {
		return nil, err
	}
	for i, row := range rows {
		if row.Ordinal >= ordinalLimit || (i != 0 && !lessRow(rows[i-1], row)) {
			return nil, errors.New("invalid segment row order or ordinal")
		}
	}
	return rows, nil
}
