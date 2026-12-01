package httpapi

import (
	"context"

	"bog/internal/patterns"
	"bog/internal/store"
)

// PatternSource supplies immutable learned state and the committed raw rows
// it describes. The model's boundary is exclusive and survives cutover.
type PatternSource interface {
	PatternModel() *patterns.Model
	OpenPatternRows(context.Context, *store.QueryWork) (PatternRows, error)
	PatternLag() uint64
}

type PatternRows interface {
	patterns.CommittedRows
	ScanBytes() uint64
}
