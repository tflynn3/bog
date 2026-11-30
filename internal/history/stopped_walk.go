package history

import (
	"context"
	"fmt"
	"os"
	"time"

	"bog/internal/checkpoint"
)

// LoadPinnedWalk validates the canonical ordinary checkpoint or the selected
// retained generation and returns its boundary and an ordered row visitor.
// The caller holds the stopped directory and publication locks through the
// walk, keeps dir open, and verifies the matching committed WAL boundary.
// The returned function borrows dir and owns no persistent open files.
func LoadPinnedWalk(ctx context.Context, dir *os.File, selected *GenerationID) (Boundary, func(context.Context, func(checkpoint.BlockRow) error) error, error) {
	name := manifestName
	if selected != nil {
		name = checkpoint.GenerationManifestName(*selected)
	}
	g, m, err := loadAuthority(ctx, dir, name)
	if err != nil {
		return Boundary{}, nil, err
	}
	if selected == nil && m.Version != 1 {
		return Boundary{}, nil, fmt.Errorf("%w: ordinary checkpoint must be v1", ErrIntegrity)
	}
	return g.info.Boundary, func(ctx context.Context, visit func(checkpoint.BlockRow) error) error {
		return g.scan(ctx, fullHistory(), visit, nil)
	}, nil
}

// Walk visits all rows of the pinned generation in timestamp and ordinal
// order, independently of HTTP admission and query budgets.
func (r *Reader) Walk(ctx context.Context, visit func(checkpoint.BlockRow) error) error {
	return r.Scan(ctx, fullHistory(), visit)
}

func fullHistory() Query {
	// The block formats support years 1 through 9999.
	return Query{Start: time.Time{}, End: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}
}
