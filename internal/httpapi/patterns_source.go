package httpapi

import (
	"context"
	"time"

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

// PatternMatchingRows optionally screens candidates before reconstructing
// their lines. It uses the same half-open bounds and serial visitor as Visit.
// Candidates that cannot be ruled out from stored values must be delivered for
// exact matching by the caller. The source charges its scan and selection to
// work and reports reconstruction even if the visitor or scan returns an error.
type PatternMatchingRows interface {
	PatternRows
	VisitMatching(ctx context.Context, start, end time.Time, from, through uint64, model *patterns.Model, predicate patterns.Predicate, work *store.QueryWork, observer *PatternQueryObserver, visit patterns.Visitor) error
}

// PatternQueryObserver tallies work for a single synchronous Patterns scan.
// A nil observer disables accounting.
type PatternQueryObserver struct {
	rawRows, fullBlocks uint64
}

// RawRowReconstructed records a successful read of one original line,
// including lines later discarded by the scan or exact matcher.
func (o *PatternQueryObserver) RawRowReconstructed() {
	if o != nil {
		o.rawRows++
	}
}

// FullBlockUnpacked records materialization of an entire raw block payload.
// Reading a WAL frame, reading a raw checkpoint directly, and decoding compact
// restart data do not unpack full blocks into original lines.
func (o *PatternQueryObserver) FullBlockUnpacked() {
	if o != nil {
		o.fullBlocks++
	}
}
