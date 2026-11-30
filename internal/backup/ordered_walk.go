package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
)

// PositionedWalk visits rows with their original, zero-based append ordinals.
// The source owns its storage pin for the entire walk. Rows may be retained by
// the visitor. The source stops on the first visitor, cancellation or I/O error.
type PositionedWalk func(context.Context, func(Row) error) error

// WalkOrdered merges a validated checkpoint stream with its committed suffix.
// Checkpoint rows must arrive in timestamp and ordinal order. Suffix rows can
// arrive in append order. Together they must cover the captured history, with
// disjoint ordinals on either side of the checkpoint boundary. The caller keeps
// both sources pinned until return, including cleanup. Either source may be nil.
// The walk owns its private sort runs in scratchParent and emits rows only after
// the suffix has been walked successfully. A visitor error stops delivery.
func WalkOrdered(ctx context.Context, scratchParent string, checkpoint, suffix PositionedWalk, visit func(Row) error) (err error) {
	sorter := referenceSorter{ctx: ctx, parent: scratchParent}
	defer func() {
		if sorter.directory != "" {
			err = errors.Join(err, os.RemoveAll(sorter.directory))
		}
	}()
	var tail *referenceRun
	if suffix != nil {
		if err := suffix(ctx, sorter.add); err != nil {
			return err
		}
		tail, err = sorter.finish()
		if err != nil {
			return err
		}
	}
	if tail != nil {
		defer func() { err = errors.Join(err, tail.file.Close()) }()
	}
	emitTailBefore := func(before *Position) error {
		for tail != nil && tail.valid && (before == nil || tail.key.less(*before)) {
			if err := ctx.Err(); err != nil {
				return err
			}
			row, err := tail.nextRow()
			if err != nil {
				return err
			}
			if err := visit(row); err != nil {
				return err
			}
		}
		return nil
	}
	if checkpoint != nil {
		if err := checkpoint(ctx, func(row Row) error {
			key := row.Position()
			if err := emitTailBefore(&key); err != nil {
				return err
			}
			return visit(row)
		}); err != nil {
			return err
		}
	}
	if err := emitTailBefore(nil); err != nil {
		return err
	}
	return ctx.Err()
}

// nextRow consumes the current valid key and its line.
func (r *referenceRun) nextRow() (Row, error) {
	line := make([]byte, r.size)
	if _, err := io.ReadFull(r.input, line); err != nil {
		return Row{}, fmt.Errorf("read reference WAL row: %w", err)
	}
	row := Row{Ordinal: r.key.Ordinal}
	row.TS, row.Line = r.key.Time, string(line)
	return row, r.advance()
}
