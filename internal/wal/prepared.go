package wal

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"runtime"
	"runtime/trace"
	"sync/atomic"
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
// summaries than validating rows. Keep this optional work bounded when
// writes share the processor with other admitted requests.
const maxContendedGramRows = 256

// Defer bulk indexes to the commit path, which usually builds them during
// WAL and selector sync. Small batches still prepare before entering the owner.
const deferredIndexFrameBytes = 32 << 10

// A short grace period covers the gap between requests on a reader's
// connection. Ingest without recent raw queries uses its normal scheduler.
const rawQueryGrace = time.Second

var rawQueryEpoch = time.Now()

// PreferSerialCommitsDuringRawReads enables one disk worker for a lone
// append when the serving PageSource has recently observed a raw query.
// The default and grouped append paths keep overlapping their disk syncs.
func (l *Log) PreferSerialCommitsDuringRawReads() {
	l.serialForRawReads.Store(true)
}

// ObserveRawQuery records admitted raw query activity for optional search
// summary preparation and the standalone commit scheduling policy.
func (l *Log) ObserveRawQuery() {
	now := time.Since(rawQueryEpoch).Nanoseconds()
	for prev := l.lastRawQuery.Load(); now > prev; prev = l.lastRawQuery.Load() {
		if l.lastRawQuery.CompareAndSwap(prev, now) {
			return
		}
	}
}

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
	bulkFrame      bool
	projector      *ingest.EventProjector
	lastRawQuery   *atomic.Int64
}

// A lone bulk frame can already have been written during group refill.
// Keep it on the concurrent commit path, which joins and reuses that write.
func (o prepareOptions) recentRawQuery() bool {
	return !o.bulkFrame && o.rawQueryActive()
}

func (o prepareOptions) rawQueryActive() bool {
	if o.lastRawQuery == nil {
		return false
	}
	last := o.lastRawQuery.Load()
	return last > 0 && time.Since(rawQueryEpoch)-time.Duration(last) < rawQueryGrace
}

// RecentRawQuery reports whether interactive raw scans have been admitted
// within the interval used to limit optional append-index work.
func (l *Log) RecentRawQuery() bool {
	return (prepareOptions{lastRawQuery: &l.lastRawQuery}).rawQueryActive()
}

// Call under mu. The immutable projector can be used after releasing mu.
func (l *Log) prepareOptions() prepareOptions {
	var opts prepareOptions
	if tail := l.captures; tail != nil {
		opts.search = tail.search != nil
		opts.lastRawQuery = &l.lastRawQuery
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
	batch.options.bulkFrame = f.End >= bulkFrameBytes
	n := uint32(len(batch.payload))
	binary.LittleEndian.PutUint32(batch.header[:], n)
	binary.LittleEndian.PutUint32(batch.header[4:], ^n)
	binary.LittleEndian.PutUint32(batch.header[8:], crc32.Checksum(batch.payload, table))
	binary.LittleEndian.PutUint32(batch.header[12:], crc32.Checksum(batch.header[:12], table))
	f.fingerprint = fingerprintFrame(batch.header, batch.payload)
}

func prepareBatchIndexes(batch preparedBatch) (preparedBatch, error) {
	if err := batch.buildIndexes(); err != nil {
		batch.release()
		return preparedBatch{}, err
	}
	return batch, nil
}

// buildIndexes changes only derived metadata. The commit I/O can read
// header and payload concurrently without taking ownership of these indexes.
func (batch *preparedBatch) buildIndexes() error {
	f := &batch.frame
	if batch.options.events {
		region := trace.StartRegion(context.Background(), "wal.prepare-events")
		scratch := preparedPostingScratch.Get().(*[maxPreparedPostings + ingest.MaxEventPostings]ingest.Posting)
		defer preparedPostingScratch.Put(scratch)
		postings, rowBytes, err := collectFramePostings(nil, batch.options.projector, scratch[:0], batch.payload, batch, f.NextOrdinal, maxPreparedPostings)
		switch {
		case err == errPreparedPostingsLimit:
			batch.options.events = false
		case err != nil:
			region.End()
			return err
		case len(postings) > 0:
			f.shortEventTimes = f.MaxTime.Sub(f.MinTime) <= time.Duration(^uint32(0))
			encoded := takePreparedPostings(len(postings) * int(f.eventPostingSize()))
			if err := encodePreparedEventPostings(encoded, f, postings); err != nil {
				putPreparedPostings(encoded)
				region.End()
				return err
			}
			batch.postings, f.eventRowBytes = encoded, rowBytes
		}
		region.End()
	}
	if batch.options.search {
		defer trace.StartRegion(context.Background(), "wal.prepare-raw-search").End()
		recentReader := batch.options.rawQueryActive()
		// Large, deferred indexes run on the durable writer's path. Even
		// with cooperative yields, building a gram filter can keep a query
		// connection waiting to run. Use time pruning and exact WAL scans
		// for these frames. Bulk event batches also avoid the expensive optional
		// gram summary: their private OCSF postings and request locators remain
		// available, and raw queries can still scan the time-pruned frame.
		contended := batch.options.contended || batch.options.events && len(batch.rows) > maxContendedGramRows
		bulkReadOverlap := recentReader && f.End >= deferredIndexFrameBytes
		if !bulkReadOverlap && (!contended || len(batch.rows) < maxContendedGramRows) {
			f.search = reserveFrameSearch()
		}
		withGrams := f.search != nil
		if f.Ordered {
			f.search = addLiteralFrameSeek(f.search, batch.records, batch.rows)
		}
		requests := newRequestFrameBuilder(batch.payload)
		requests.records = batch.records
		complete := true
		var grams gramChunkCache
		if recentReader {
			// Limit scheduling handoffs even for a maximum-sized frame.
			grams.yieldBytes = max(16<<10, len(batch.payload)/16)
		}
		for i, row := range batch.rows {
			if withGrams {
				grams.add(f.search, row.Line)
			}
			complete = complete && requests.add(i, row)
			if !complete && !withGrams {
				break
			}
		}
		if complete {
			f.requests = requests.publish()
		}
	}
	return nil
}

func (b *preparedBatch) release() {
	b.frame.search.release()
	b.frame.requests.release()
	if b.postings != nil {
		putPreparedPostings(b.postings)
	}
	*b = preparedBatch{}
}

// Long runs of common text produce the same bitmap bits. Skip exact duplicate
// chunks within a frame. Eight bytes of overlap cover every indexed window,
// including those that cross a chunk boundary. Collisions only cost work.
type gramChunkCache struct {
	chunks     [512]string
	bytes      int
	yieldBytes int
}

var gramChunkSeed = maphash.MakeSeed()

func (c *gramChunkCache) add(summary *frameSearchSummary, line string) {
	const size, overlap = 32, 8
	// Preparing Bloom filters can occupy a processor for several
	// milliseconds. Give runnable readers a turn before working through
	// another slice of input, even when a single line is very large.
	for {
		chunk := line[:min(size, len(line))]
		slot := maphash.String(gramChunkSeed, chunk) % uint64(len(c.chunks))
		if c.chunks[slot] != chunk {
			c.chunks[slot] = chunk
			summary.addLine(chunk)
			c.bytes += len(chunk)
			if c.yieldBytes != 0 && c.bytes >= c.yieldBytes {
				c.bytes = 0
				runtime.Gosched()
			}
		}
		if len(line) <= size {
			return
		}
		line = line[size-overlap:]
	}
}
