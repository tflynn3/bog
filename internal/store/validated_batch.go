package store

import (
	"bytes"
	"context"
	"slices"
	"time"
)

// ValidatedBatch binds an immutable NDJSON payload to its canonical rows. Its
// zero value is invalid. Copies can be reused while the payload is valid.
type ValidatedBatch struct {
	payload         []byte
	rows            []Row
	spans           []recordSpan
	bounds          BatchBounds
	sharedTextBytes int
}

type recordSpan struct{ start, end uint32 }

// BatchBounds describes the validated rows in wire order.
type BatchBounds struct {
	MinTime, MaxTime        time.Time
	LineBytes, MaxLineBytes int
	Ordered                 bool
}

// ValidatedBatchAppender is the ingest operation for a batch already decoded
// by the request handler. Success confirms durable, query-visible publication.
// The appender may retain the decoded rows. It finishes using the batch
// and its payload before returning, including on failure.
type ValidatedBatchAppender interface {
	AppendValidatedContext(context.Context, ValidatedBatch) error
}

// DecodeValidatedBatch validates and takes a private copy of the payload.
func DecodeValidatedBatch(payload []byte) (ValidatedBatch, error) {
	if len(payload) > MaxBatch {
		return ValidatedBatch{}, errBatchTooLarge
	}
	return DecodeBorrowedValidatedBatch(bytes.Clone(payload))
}

// DecodeOwnedValidatedBatch takes ownership of the caller's private body
// buffer. The caller must no longer access its backing storage, which may
// also back the line strings in decoded rows.
func DecodeOwnedValidatedBatch(payload []byte) (ValidatedBatch, error) {
	return decodeValidatedBatch(payload, true)
}

// DecodeBorrowedValidatedBatch validates payload without copying it. Keep
// payload unchanged while using the batch. Decoded rows own their line text.
func DecodeBorrowedValidatedBatch(payload []byte) (ValidatedBatch, error) {
	return decodeValidatedBatch(payload, false)
}

func decodeValidatedBatch(payload []byte, owned bool) (ValidatedBatch, error) {
	if len(payload) > MaxBatch {
		return ValidatedBatch{}, errBatchTooLarge
	}
	// Reserve the ordinary batch size once. Blank lines are legal, so
	// cap the estimate before allocating row storage.
	capacity := min(1024, bytes.Count(payload, []byte{'\n'})+1)
	b := ValidatedBatch{
		payload: payload,
		rows:    make([]Row, 0, capacity),
		spans:   make([]recordSpan, 0, capacity),
		bounds:  BatchBounds{Ordered: true},
	}
	var sharedText *int
	if owned {
		sharedText = &b.sharedTextBytes
	}
	if err := visitBatchText(payload, true, sharedText, func(row Row, offset int, line []byte) error {
		bounds := &b.bounds
		switch {
		case len(b.rows) == 0:
			bounds.MinTime, bounds.MaxTime = row.TS, row.TS
		case bounds.Ordered && !row.TS.Before(bounds.MaxTime):
			bounds.MaxTime = row.TS
		default:
			bounds.Ordered = false
			if row.TS.Before(bounds.MinTime) {
				bounds.MinTime = row.TS
			}
			if row.TS.After(bounds.MaxTime) {
				bounds.MaxTime = row.TS
			}
		}
		bounds.LineBytes += len(row.Line)
		bounds.MaxLineBytes = max(bounds.MaxLineBytes, len(row.Line))
		b.rows = append(b.rows, row)
		b.spans = append(b.spans, recordSpan{uint32(offset), uint32(offset + len(line))})
		return nil
	}); err != nil {
		return ValidatedBatch{}, err
	}
	if cap(b.rows)-len(b.rows) > 3 {
		// Blank physical lines can make the estimate much larger than
		// the canonical rows that live delivery may keep.
		b.rows = append(make([]Row, 0, len(b.rows)), b.rows...)
	}
	return b, nil
}

// Rows returns a copy of the canonical rows in input order.
func (b ValidatedBatch) Rows() []Row { return slices.Clone(b.rows) }

// Payload returns a copy of the original NDJSON bytes, including blank lines
// and the original timestamp and string encodings.
func (b ValidatedBatch) Payload() []byte { return bytes.Clone(b.payload) }

// Borrow returns the immutable payload and canonical rows to internal storage
// consumers. Never write through either slice. The payload is valid for the
// lifetime of the batch, and the decoded rows can outlive the batch.
func (b ValidatedBatch) Borrow() ([]byte, []Row) {
	return b.payload[:len(b.payload):len(b.payload)], b.rows[:len(b.rows):len(b.rows)]
}

// RecordCount returns the number of validated records, or zero for an invalid batch.
func (b ValidatedBatch) RecordCount() int { return len(b.rows) }

// Bounds returns metadata computed during validation.
func (b ValidatedBatch) Bounds() BatchBounds { return b.bounds }

// RetainedTextBytes accounts for decoded line text and any body backing that
// stays alive with the rows. Decoder chunk slack is charged separately.
func (b ValidatedBatch) RetainedTextBytes() int {
	if b.sharedTextBytes != 0 {
		return b.bounds.LineBytes - b.sharedTextBytes + cap(b.payload)
	}
	return b.bounds.LineBytes
}

// Record returns the original bytes of row i and their byte offset in the
// payload. Line separators and blank records are excluded. The bytes follow
// the same immutability and lifetime rules as Borrow.
func (b ValidatedBatch) Record(i int) (int, []byte) {
	span := b.spans[i]
	return int(span.start), b.payload[span.start:span.end:span.end]
}
