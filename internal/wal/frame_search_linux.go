package wal

import (
	"bytes"
	"context"
	"io"
	"math/bits"
	"sort"
	"strings"
	"time"

	"bog/internal/store"
)

// WholeFrame owns a verified frame's backing. The caller releases it after
// delivery, including if the payload cannot be used for the response.
type WholeFrame struct {
	data []byte
	Rows int
}

func (f WholeFrame) Payload() []byte {
	if f.data == nil {
		return nil
	}
	return f.data[frameHeader:]
}

func (f *WholeFrame) Release() {
	store.PutBatchBuffer(f.data)
	*f = WholeFrame{}
}

// ReadWholeFrame returns verified NDJSON when exactly one sorted frame
// intersects the requested range and every row in it fits the request. The
// optional allow callback runs after metadata selection and before any I/O.
func (c *Capture) ReadWholeFrame(ctx context.Context, start, end time.Time, maxRows, maxBytes int,
	work *store.QueryWork, allow func() (bool, error),
) (WholeFrame, error) {
	if err := ctx.Err(); err != nil {
		return WholeFrame{}, err
	}
	if !start.Before(end) || maxRows <= 0 || maxBytes < 64<<10 {
		return WholeFrame{}, nil
	}
	frames := c.lease.frames
	if len(frames) == 0 {
		return WholeFrame{}, nil
	}
	if c.Ordered() {
		if err := work.Charge(2); err != nil {
			return WholeFrame{}, err
		}
		if !frames[0].MinTime.Before(end) || frames[len(frames)-1].MaxTime.Before(start) {
			return WholeFrame{}, nil
		}
	}
	var match *Frame
	err := c.visitLiteralFrames(start, end, work, func(f *Frame) error {
		if err := work.Charge(1); err != nil {
			return err
		}
		if f.MaxTime.Before(start) || !f.MinTime.Before(end) {
			return nil
		}
		size := f.End - f.Start - frameHeader
		if match != nil || !f.Ordered || f.MinTime.Before(start) || !f.MaxTime.Before(end) ||
			size < 64<<10 || size > int64(maxBytes) || f.NextOrdinal-f.FirstOrdinal > uint64(maxRows) {
			return io.EOF
		}
		match = f
		return nil
	})
	if err == io.EOF || err == nil && match == nil {
		return WholeFrame{}, nil
	}
	if err != nil {
		return WholeFrame{}, err
	}
	if allow != nil {
		ok, err := allow()
		if !ok || err != nil {
			return WholeFrame{}, err
		}
	}
	size := match.End - match.Start
	count := int(match.NextOrdinal - match.FirstOrdinal)
	if err = work.Charge(uint64((size+4095)/4096), uint64(count)); err != nil {
		return WholeFrame{}, err
	}
	data := store.TakeBatchBuffer(int(size))
	err = c.withCaptureFile(func(input io.ReaderAt) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return match.readVerified(input, data)
	})
	if err != nil {
		store.PutBatchBuffer(data)
		return WholeFrame{}, err
	}
	return WholeFrame{data: data, Rows: count}, nil
}

// A small number of monotone runs keeps in-order intake and interleaved
// backfill independently seekable. A frame belongs to one run or to the
// exact-scan overflow, so storage is one frame index per committed frame.
// Captures copy the slice headers. Published entries are never overwritten.
type frameTimeIndex struct {
	runs     [8][]uint32
	overflow []uint32
}

func (index *frameTimeIndex) add(frame Frame, prefix []Frame) {
	id := uint32(len(prefix))
	for i, run := range index.runs {
		if len(run) != 0 {
			last := &prefix[run[len(run)-1]]
			if frame.MinTime.Before(last.MinTime) || frame.MaxTime.Before(last.MaxTime) {
				continue
			}
		}
		index.runs[i] = append(run, id)
		return
	}
	index.overflow = append(index.overflow, id)
}

func (index *frameTimeIndex) covers(n int) bool {
	count := len(index.overflow)
	for _, run := range index.runs {
		count += len(run)
	}
	return count == n
}

// ScanLiteral visits original rows matching a case-sensitive substring in
// [start, end) and strictly after the optional (timestamp, ordinal) position.
// An empty literal includes every eligible row. Ordered captures visit in
// timestamp and ordinal order. Unordered captures may visit in any order.
// The scan stops on cancellation, work exhaustion, or a read or visitor error.
// It holds the captured file and its metadata for the full operation.
func (c *Capture) ScanLiteral(ctx context.Context, start, end time.Time, literal string, after *store.TailPosition,
	work *store.QueryWork, visit func(uint64, store.Row) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.withCaptureFile(func(input io.ReaderAt) error {
		if after != nil && after.Time.After(start) {
			start = after.Time
		}
		if !start.Before(end) {
			return work.Charge()
		}

		reader := frameRowReader{input: input}
		probeCount := uint64(store.RetainedByteGramProbeCount(literal))
		var probes store.RetainedByteGramProbes
		match := func(ordinal uint64, row store.Row) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if row.TS.Before(start) || !row.TS.Before(end) ||
				after != nil && row.TS.Equal(after.Time) && ordinal <= after.Ordinal {
				return nil
			}
			if literal != "" {
				if err := work.Charge(uint64(len(row.Line))); err != nil {
					return err
				}
				if !strings.Contains(row.Line, literal) {
					return nil
				}
			}
			return visit(ordinal, row)
		}
		err := c.visitLiteralFrames(start, end, work, func(frame *Frame) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work.Charge(1); err != nil {
				return err
			}
			if frame.MaxTime.Before(start) || !frame.MinTime.Before(end) ||
				after != nil && frame.MaxTime.Equal(after.Time) && frame.NextOrdinal-1 <= after.Ordinal {
				return nil
			}
			if frame.search != nil && probeCount != 0 {
				if probes.Count() == 0 {
					if err := work.Charge(probeCount); err != nil {
						return err
					}
					probes = store.PrepareRetainedByteGramProbes(make([]uint64, probeCount), literal)
				}
				if err := work.Charge(probeCount); err != nil {
					return err
				}
				// The operation pins the tail, which owns this immutable
				// filter. Frame.MayContain also supports unpinned values.
				if !frame.search.filter.MayContain(probes) {
					return nil
				}
			}
			if err := work.Charge(uint64(frame.End-frame.Start+4095)/4096, frame.NextOrdinal-frame.FirstOrdinal); err != nil {
				return err
			}
			// Time-only reads close to an ordered frame's end can find the
			// lower bound by decoding from the last record backward. Use the
			// average row spacing to predict a short probe.
			const estimatedSuffixRows = 8
			count := frame.NextOrdinal - frame.FirstOrdinal
			if literal == "" && after == nil && frame.Ordered && frame.End-frame.Start >= 64<<10 &&
				count > 2*literalSuffixRows && frame.MinTime.Before(start) &&
				frame.MaxTime.Sub(start) <= frame.MaxTime.Sub(frame.MinTime)/time.Duration(count)*estimatedSuffixRows &&
				work.CanCharge(literalSuffixWork) {
				return reader.scanTimeFrameSuffix(frame, start, work, match)
			}
			return reader.scanLiteral(frame, start, work, match)
		})
		if err != nil {
			return err
		}
		return ctx.Err()
	})
}

// scanTimeFrameSuffix verifies the entire captured extent before using the
// recorded order and count. A timestamp strictly below start proves coverage,
// even if a run of equal timestamps crosses the boundary of the probe.
func (r *frameRowReader) scanTimeFrameSuffix(frame *Frame, start time.Time, work *store.QueryWork,
	visit func(uint64, store.Row) error,
) error {
	data := store.TakeBatchBuffer(int(frame.End - frame.Start))
	defer store.PutBatchBuffer(data)
	if err := frame.readChecked(r.input, data, frame.fingerprint.matchesLiteralFrame); err != nil {
		return err
	}
	payload := data[frameHeader:]
	lo, end := max(0, len(payload)-literalSuffixBytes), len(payload)
	if end > 0 && payload[end-1] == '\n' {
		end--
	}
	var rows [literalSuffixRows]store.Row
	count := 0
	for range literalSuffixRows {
		if end <= lo {
			break
		}
		prev := bytes.LastIndexByte(payload[lo:end], '\n')
		if prev < 0 && lo != 0 {
			break // The first record in the byte window might be partial.
		}
		line := lo + prev + 1
		var row store.Row
		found := false
		if err := store.VisitDecodedRecords(payload[line:end], func(decoded store.Row, _ int, _ []byte) error {
			row, found = decoded, true
			return nil
		}); err != nil {
			return err
		}
		end = line - 1
		if !found {
			continue // Blank physical lines have no ordinal.
		}
		if row.TS.Before(start) {
			for i := count - 1; i >= 0; i-- {
				if err := visit(frame.NextOrdinal-1-uint64(i), rows[i]); err != nil {
					return err
				}
			}
			return nil
		}
		rows[count] = row
		count++
	}
	// A dense tie or a long record can extend beyond the probe. Decode the
	// verified buffer in order and charge for the work repeated by the probe.
	if err := work.Charge(literalSuffixWork); err != nil {
		return err
	}
	next := frame.FirstOrdinal
	return store.VisitDecoded(payload, func(row store.Row) error {
		err := visit(next, row)
		next++
		return err
	})
}

func (c *Capture) visitLiteralFrames(start, end time.Time, work *store.QueryWork, visit func(*Frame) error) error {
	frames := c.lease.frames
	index := &c.lease.times
	if c.Ordered() || !index.covers(len(frames)) {
		frames, err := c.framesInRange(start, end, work)
		if err != nil {
			return err
		}
		for i := range frames {
			if err := visit(&frames[i]); err != nil {
				return err
			}
		}
		return nil
	}
	for _, run := range index.runs {
		if len(run) == 0 {
			continue
		}
		if err := work.Charge(2); err != nil {
			return err
		}
		if frames[run[len(run)-1]].MaxTime.Before(start) || !frames[run[0]].MinTime.Before(end) {
			continue
		}
		if err := work.Charge(uint64(2 * bits.Len(uint(len(run))))); err != nil {
			return err
		}
		lo := sort.Search(len(run), func(i int) bool { return !frames[run[i]].MaxTime.Before(start) })
		hi := lo + sort.Search(len(run)-lo, func(i int) bool { return !frames[run[lo+i]].MinTime.Before(end) })
		for _, id := range run[lo:hi] {
			if err := visit(&frames[id]); err != nil {
				return err
			}
		}
	}
	for _, id := range index.overflow {
		if err := visit(&frames[id]); err != nil {
			return err
		}
	}
	return nil
}
