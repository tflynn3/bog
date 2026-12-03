package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"sync"
	"time"

	"bog/internal/ingest"
	"bog/internal/store"
)

// Limit speculative posting scratch per batch. Exceptionally dense batches
// use the WAL owner's single-frame scratch, as do stale mapping preparations.
const (
	preparedPostingIndexBits = 12
	maxPreparedPostings      = 1 << preparedPostingIndexBits
)

// A large frame can spend more time constructing disposable byte-gram
// summaries than validating rows. During concurrent ingest, favor smaller
// summaries and use the existing exact, time-pruned scan for larger frames.
const maxContendedGramRows = 256

var errPreparedPostingsLimit = errors.New("WAL prepared posting limit")

// Preparation needs no file, tail pin, offset, or global ordinal. Only the
// owner can consume these artifacts and transfer the summary to a live tail.
type preparedBatch struct {
	payload   []byte
	rows      []store.Row
	records   store.ValidatedBatch
	header    [frameHeader]byte
	frame     Frame
	postings  []byte
	options   prepareOptions
	liveBytes int
}

type prepareOptions struct {
	search, events bool
	contended      bool
	projector      *ingest.EventProjector
}

// Call under mu. The immutable projector can be used after releasing mu.
func (l *Log) prepareOptions() prepareOptions {
	var opts prepareOptions
	if tail := l.captures; tail != nil {
		opts.search = tail.search != nil
		opts.contended = l.appendPeak > 1
		opts.events = tail.events != nil
		opts.projector = l.projector
	}
	return opts
}

func (l *Log) prepareBatch(payload []byte, rows []store.Row, opts prepareOptions) (preparedBatch, error) {
	batch := preparedBatch{payload: payload, options: opts,
		rows: make([]store.Row, 0, min(len(rows), 1024)), liveBytes: liveBackingBytes(payload)}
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
		// The decoded rows own their strings. Never retain an Append caller's
		// slice or a line that might be a substring of a much larger allocation.
		batch.rows = append(batch.rows, row)
		batch.liveBytes += liveRowBytes + len(row.Line)
		return f.add(row, &last)
	})
	if err != nil {
		return preparedBatch{}, fmt.Errorf("invalid WAL batch: %w", err)
	}
	if f.NextOrdinal != uint64(len(rows)) {
		return preparedBatch{}, errors.New("WAL batch row count differs from payload")
	}
	return completePreparation(batch)
}

func (l *Log) prepareValidatedBatch(validated store.ValidatedBatch, opts prepareOptions) (preparedBatch, error) {
	batch, err := prepareValidatedFrames(validated, opts)
	if err != nil {
		return preparedBatch{}, err
	}
	return prepareBatchIndexes(batch)
}

func prepareValidatedFrames(validated store.ValidatedBatch, opts prepareOptions) (preparedBatch, error) {
	payload, rows := validated.Borrow()
	if len(rows) == 0 {
		return preparedBatch{}, errors.New("invalid WAL batch: empty batch")
	}
	bounds := validated.Bounds()
	batch := preparedBatch{
		payload: payload, rows: rows, records: validated, options: opts,
		liveBytes: liveBackingBytes(payload) + liveRowBytes*len(rows) + bounds.LineBytes,
		frame: Frame{
			NextOrdinal: uint64(len(rows)), MinTime: bounds.MinTime, MaxTime: bounds.MaxTime,
			MaxLineBytes: bounds.MaxLineBytes, Ordered: bounds.Ordered,
		},
	}
	prepareFrameHeader(&batch)
	return batch, nil
}

func liveBackingBytes(payload []byte) int {
	if len(payload) >= store.DecodedLineSlack {
		return liveBatchBytes + store.DecodedLineSlack
	}
	return liveBatchBytes
}

func completePreparation(batch preparedBatch) (preparedBatch, error) {
	prepareFrameHeader(&batch)
	return prepareBatchIndexes(batch)
}

func prepareFrameHeader(batch *preparedBatch) {
	f := &batch.frame
	f.End = frameHeader + int64(len(batch.payload))
	n := uint32(len(batch.payload))
	binary.LittleEndian.PutUint32(batch.header[:], n)
	binary.LittleEndian.PutUint32(batch.header[4:], ^n)
	binary.LittleEndian.PutUint32(batch.header[8:], crc32.Checksum(batch.payload, table))
	binary.LittleEndian.PutUint32(batch.header[12:], crc32.Checksum(batch.header[:12], table))
	f.fingerprint = fingerprintFrame(batch.header, batch.payload)
}

func prepareBatchIndexes(batch preparedBatch) (preparedBatch, error) {
	if err := batch.buildIndexes(false); err != nil {
		batch.release()
		return preparedBatch{}, err
	}
	return batch, nil
}

// buildIndexes changes only derived metadata. The commit I/O can read
// header and payload concurrently without taking ownership of these indexes.
func (batch *preparedBatch) buildIndexes(parallel bool) error {
	// A lone large request can build its raw summaries and private
	// postings together while the WAL and selector sync. The builders
	// read the same validated rows and own disjoint derived fields.
	if parallel && batch.options.events && batch.options.search &&
		(!batch.options.contended || len(batch.rows) <= maxContendedGramRows) {
		var raw sync.WaitGroup
		raw.Go(batch.buildSearchIndexes)
		err := batch.buildEventIndex()
		raw.Wait()
		return err
	}
	if err := batch.buildEventIndex(); err != nil {
		return err
	}
	batch.buildSearchIndexes()
	return nil
}

func (batch *preparedBatch) buildEventIndex() error {
	f := &batch.frame
	if batch.options.events {
		scratch := preparedPostingScratch.Get().(*[maxPreparedPostings + ingest.MaxEventPostings]ingest.Posting)
		defer preparedPostingScratch.Put(scratch)
		postings, rowBytes, err := collectFramePostings(nil, batch.options.projector, scratch[:0], batch.payload, batch, f.NextOrdinal, maxPreparedPostings)
		switch {
		case err == errPreparedPostingsLimit:
			batch.options.events = false
		case err != nil:
			return err
		case len(postings) > 0:
			buf := eventPostingBuffers.Get().(*eventPostingBuffer)
			f.shortEventTimes = f.MaxTime.Sub(f.MinTime) <= time.Duration(^uint32(0))
			encoded := buf[:len(postings)*int(f.eventPostingSize())]
			if err := encodePreparedEventPostings(encoded, f, postings); err != nil {
				eventPostingBuffers.Put(buf)
				return err
			}
			batch.postings, f.eventRowBytes = encoded, rowBytes
		}
	}
	return nil
}

func (batch *preparedBatch) buildSearchIndexes() {
	f := &batch.frame
	if batch.options.search {
		if !batch.options.contended || len(batch.rows) <= maxContendedGramRows {
			f.search = reserveFrameSearch()
		}
		requests := newRequestFrameBuilder(batch.payload)
		requests.records = batch.records
		complete := true
		var grams gramChunkCache
		for i, row := range batch.rows {
			if f.search != nil {
				grams.add(f.search, row.Line)
			}
			complete = complete && requests.add(i, row)
			if !complete && f.search == nil {
				break
			}
		}
		if complete {
			f.requests = requests.publish()
		}
	}
}

func (b *preparedBatch) release() {
	b.frame.search.release()
	b.frame.requests.release()
	if b.postings != nil {
		eventPostingBuffers.Put((*eventPostingBuffer)(b.postings[:cap(b.postings)]))
	}
	*b = preparedBatch{}
}

// Long runs of common text produce the same bitmap bits. Skip exact duplicate
// chunks within a frame. Eight bytes of overlap cover every indexed window,
// including those that cross a chunk boundary. Collisions only cost work.
type gramChunkCache [512]string

var gramChunkSeed = maphash.MakeSeed()

func (c *gramChunkCache) add(summary *frameSearchSummary, line string) {
	const size, overlap = 32, 8
	for len(line) > overlap {
		chunk := line[:min(size, len(line))]
		slot := maphash.String(gramChunkSeed, chunk) % uint64(len(c))
		if c[slot] != chunk {
			c[slot] = chunk
			summary.addLine(chunk)
		}
		if len(line) <= size {
			return
		}
		line = line[size-overlap:]
	}
	summary.addLine(line)
}
