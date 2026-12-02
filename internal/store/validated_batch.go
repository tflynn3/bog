package store

import (
	"bytes"
	"context"
	"slices"
)

// ValidatedBatch binds an owned NDJSON payload to its canonical rows. Its zero
// value is invalid. Copies share immutable storage and can be reused for retries.
type ValidatedBatch struct {
	payload []byte
	rows    []Row
}

// ValidatedBatchAppender is the ingest operation for a batch already decoded
// by the request handler. Success confirms durable, query-visible publication.
type ValidatedBatchAppender interface {
	AppendValidatedContext(context.Context, ValidatedBatch) error
}

// DecodeValidatedBatch validates and takes a private copy of the payload.
func DecodeValidatedBatch(payload []byte) (ValidatedBatch, error) {
	if len(payload) > MaxBatch {
		return ValidatedBatch{}, errBatchTooLarge
	}
	payload = bytes.Clone(payload)
	// Reserve the ordinary batch size once. Blank lines are legal, so
	// cap the estimate before allocating row storage.
	rows := make([]Row, 0, min(1024, bytes.Count(payload, []byte{'\n'})+1))
	rows, err := decodeBatch(rows, payload, true)
	if err != nil {
		return ValidatedBatch{}, err
	}
	return ValidatedBatch{payload: payload, rows: rows}, nil
}

// Rows returns a copy of the canonical rows in input order.
func (b ValidatedBatch) Rows() []Row { return slices.Clone(b.rows) }

// Payload returns a copy of the original NDJSON bytes, including blank lines
// and the original timestamp and string encodings.
func (b ValidatedBatch) Payload() []byte { return bytes.Clone(b.payload) }
