package main

import (
	"context"
	"os"

	"bog/internal/checkpoint"
	"bog/internal/store"
)

// storagePolicy is fixed before the directory owner recovers its authority.
type storagePolicy struct {
	archives     bool
	ocsfDisabled bool
	archive      *s3Archive
}

func (p storagePolicy) publisher(root *os.Root, dir *os.File, budget *checkpoint.Budget) *checkpoint.Publisher {
	if p.archives {
		return checkpoint.NewSharedTemplateArchivePublisher(root, dir, budget)
	}
	return checkpoint.NewPackedPublisher(root, dir, budget)
}

var _ checkpoint.LiveRecoveryView = (*retainedView)(nil)

func (v *retainedView) VerifyCheckpointPredecessor(ctx context.Context, dir *os.File, id [32]byte, manifest *checkpoint.Manifest) error {
	return v.reader.VerifyCheckpointPredecessor(ctx, dir, id, manifest)
}

func (v *retainedView) ScanCheckpointPrefix(ctx context.Context, cutoff int64, ordinal uint64, visit func(uint64, []store.Row) error) ([32]byte, error) {
	return v.tail.ScanCheckpointPrefix(ctx, v.point.CoveredOffset, cutoff, v.point.NextOrdinal, ordinal, visit)
}
