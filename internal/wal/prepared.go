package wal

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// Limit speculative posting scratch per batch. Exceptionally dense batches
// use the WAL owner's single-frame scratch, as do stale mapping preparations.
const maxPreparedPostings = 4096

var errPreparedPostingsLimit = errors.New("WAL prepared posting limit")

// Preparation needs no file, tail pin, offset, or global ordinal. Only the
// owner can consume these artifacts and transfer the summary to a live tail.
type preparedBatch struct {
	payload  []byte
	rows     []store.Row
	header   [frameHeader]byte
	frame    Frame
	postings []ingest.Posting
	options  prepareOptions
}

type prepareOptions struct {
	search, events bool
	projector      *ingest.EventProjector
}

// Call under mu. The immutable projector can be used after releasing mu.
func (l *Log) prepareOptions() prepareOptions {
	var opts prepareOptions
	if tail := l.captures; tail != nil {
		opts.search = tail.search != nil
		opts.events = tail.events != nil
		opts.projector = l.projector
	}
	return opts
}

func (l *Log) prepareBatch(payload []byte, rows []store.Row, opts prepareOptions) (preparedBatch, error) {
	batch := preparedBatch{payload: payload, rows: rows, options: opts}
	if l.s != nil {
		// Use the same canonical rows for store publication and recovery.
		batch.rows = nil
	}
	f := &batch.frame
	var last time.Time
	err := store.VisitDecoded(payload, func(row store.Row) error {
		i := f.NextOrdinal
		if i >= uint64(len(rows)) {
			return errors.New("WAL batch row count differs from payload")
		}
		if !row.TS.Equal(rows[i].TS) || row.Line != rows[i].Line {
			return fmt.Errorf("WAL batch row %d differs from payload", i)
		}
		if l.s != nil {
			batch.rows = append(batch.rows, row)
		}
		return f.add(row, &last)
	})
	if err != nil {
		return preparedBatch{}, fmt.Errorf("invalid WAL batch: %w", err)
	}
	if f.NextOrdinal != uint64(len(rows)) {
		return preparedBatch{}, errors.New("WAL batch row count differs from payload")
	}
	f.End = frameHeader + int64(len(payload))
	f.payloadDigest = sha256.Sum256(payload)
	n := uint32(len(payload))
	binary.LittleEndian.PutUint32(batch.header[:], n)
	binary.LittleEndian.PutUint32(batch.header[4:], ^n)
	binary.LittleEndian.PutUint32(batch.header[8:], crc32.Checksum(payload, table))
	binary.LittleEndian.PutUint32(batch.header[12:], crc32.Checksum(batch.header[:12], table))
	if opts.events {
		batch.postings, f.eventRowBytes, err = collectFramePostings(nil, opts.projector, nil, payload, batch.rows, f.NextOrdinal, maxPreparedPostings)
		if err == errPreparedPostingsLimit {
			batch.options.events = false
		} else if err != nil {
			return preparedBatch{}, err
		}
	}
	if opts.search {
		f.search = reserveFrameSearch()
		if f.search != nil {
			for _, row := range batch.rows {
				f.search.addLine(row.Line)
			}
		}
	}
	return batch, nil
}

func (b *preparedBatch) release() {
	b.frame.search.release()
	*b = preparedBatch{}
}
