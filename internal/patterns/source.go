// Package patterns learns bounded, inferred templates from committed log rows.
package patterns

import (
	"context"
	"time"

	"bog/internal/store"
)

// Visitor receives an authoritative row and its stable append ordinal. The
// source may reuse the line's backing memory after the callback returns.
type Visitor func(ordinal uint64, row store.Row) error

// CommittedRows pins one retained recovery point. Visit visits each eligible
// row exactly once in the half-open time and ordinal ranges, in any order.
type CommittedRows interface {
	NextOrdinal() uint64
	Visit(ctx context.Context, start, end time.Time, from, through uint64, work *store.QueryWork, visit Visitor) error
	Close() error
}

type OpenRows func(context.Context, *store.QueryWork) (CommittedRows, error)
