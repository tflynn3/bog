package store

import (
	"bytes"
	"context"
	"slices"
)

// ValidatedBatch binds an immutable NDJSON payload to its canonical rows. Its
// zero value is invalid. Copies can be reused while the payload is valid.
type ValidatedBatch struct {
	payload []byte
	rows    []Row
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
	return DecodeOwnedValidatedBatch(bytes.Clone(payload))
}

// DecodeOwnedValidatedBatch takes ownership of the caller's private body
// buffer. The caller must no longer access its backing storage.
func DecodeOwnedValidatedBatch(payload []byte) (ValidatedBatch, error) {
	return DecodeBorrowedValidatedBatch(payload)
}

// DecodeBorrowedValidatedBatch validates payload without copying it. Keep
// payload unchanged while using the batch. Decoded rows own their line text.
func DecodeBorrowedValidatedBatch(payload []byte) (ValidatedBatch, error) {
	if len(payload) > MaxBatch {
		return ValidatedBatch{}, errBatchTooLarge
	}
	// Reserve the ordinary batch size once. Blank lines are legal, so
	// cap the estimate before allocating row storage.
	rows := make([]Row, 0, min(1024, bytes.Count(payload, []byte{'\n'})+1))
	rows, err := decodeBatch(rows, payload, true)
	if err != nil {
		return ValidatedBatch{}, err
	}
	if cap(rows)-len(rows) > 3 {
		// Blank physical lines can make the estimate much larger than
		// the canonical rows that live delivery may keep.
		rows = append(make([]Row, 0, len(rows)), rows...)
	}
	return ValidatedBatch{payload: payload, rows: rows}, nil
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
