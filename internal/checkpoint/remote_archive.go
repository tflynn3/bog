package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
)

// BlockLayout is the decoder metadata needed to reopen a verified sealed run
// without reading its object at startup. The placement binds it to the exact
// block digest and the manifest supplies the block size, decoded size and rows.
type BlockLayout struct {
	Version, Start uint32
}

func (r BlockReader) Layout() BlockLayout {
	return BlockLayout{Version: r.version, Start: uint32(r.start.offset)}
}

func (layout BlockLayout) Restore(meta Segment, info BlockInfo) (BlockReader, error) {
	if !meta.validateSizes() || meta.ArchiveRows == 0 || !validBlockTime(info.MinTime) || !validBlockTime(info.MaxTime) || info.MinTime.After(info.MaxTime) {
		return BlockReader{}, errBlock
	}
	r := BlockReader{Info: info, size: meta.Size, version: layout.Version, start: BlockPosition{offset: int64(layout.Start)}}
	r.Info.Rows = int(meta.ArchiveRows)
	r.Info.DecodedSize = int(meta.rawSize())
	if r.Info.Rows > (r.Info.DecodedSize-blockHeaderSize)/blockRowSize || layout.Start >= uint32(meta.Size) {
		return BlockReader{}, errBlock
	}
	switch layout.Version {
	case rawBlockVersion:
		if layout.Start != blockHeaderSize || meta.DecodedSize != 0 {
			return BlockReader{}, errBlock
		}
	case dictionaryBlockVersion:
		if layout.Start <= dictionaryStart || layout.Start > dictionaryStart+maxDictionaryBytes {
			return BlockReader{}, errBlock
		}
		r.Info.DictionaryRows = r.Info.Rows
	case packedBlockVersion, typedBlockVersion, groupedBlockVersion, archiveBlockVersion:
		if layout.Start < packedPrefix || layout.Start > packedPrefix+1<<16-1 {
			return BlockReader{}, errBlock
		}
		r.Info.DictionaryRows, r.Info.PackedRows = r.Info.Rows, r.Info.Rows
	default:
		return BlockReader{}, errBlock
	}
	if err := meta.CheckBlock(r.Info); err != nil {
		return BlockReader{}, err
	}
	return r, nil
}

// RecoverPlacedRecoveryView settles a pending publication when sealed blocks
// can have durable remote placements. validate checks the selected manifest's
// local blocks and placement metadata under the publication lock.
func (p *Publisher) RecoverPlacedRecoveryView(ctx context.Context, view RecoveryView, validate func(*Manifest, [32]byte) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if view == nil || validate == nil || p.stage.budget == nil {
		return os.ErrInvalid
	}
	if !p.mu.TryLock() {
		return syscall.EWOULDBLOCK
	}
	defer p.mu.Unlock()
	pub, lock, err := lockOwnedPublication(p.root, p.dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	pub.cleanupContext = ctx
	info, err := p.root.Lstat(stageDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if info != nil {
		if err := checkStaging(info); err != nil {
			return err
		}
	}
	point := view.Point()
	if err := checkViewPoint(point, p.stage.budget.limit[ReplayTailBytes]); err != nil {
		return err
	}
	m, err := readViewManifest(ctx, view, point)
	if err != nil {
		return err
	}
	if err := validate(m, point.Generation); err != nil {
		return fmt.Errorf("validate placed checkpoint: %w", err)
	}
	if _, _, err := scanView(ctx, view, point, point.CoveredOffset, point.NextOrdinal, nil); err != nil {
		return err
	}
	if err := p.dir.Sync(); err != nil {
		return err
	}
	if info != nil {
		if err := pub.recoverStaging(info, m, GenerationManifestName(point.Generation)); err != nil {
			return errors.Join(ErrPublicationUncertain, err)
		}
	}
	p.stage.settle()
	return nil
}
