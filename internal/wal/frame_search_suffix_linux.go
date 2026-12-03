package wal

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
	"runtime/trace"
	"sort"
	"sync"
	"time"

	"bog/internal/store"
)

const (
	literalSuffixRows  = 32
	literalSuffixBytes = 8 << 10
	literalSuffixWork  = literalSuffixRows + literalSuffixBytes/4096
)

// Repeated narrow scans still read the entire frame from the pinned file.
// Keep a bounded copy of recently verified bytes so those scans can compare
// the whole read directly instead of hashing the same payload twice.
// Four slots cap the total retained backing at 1 MiB across all owners.
const literalFrameVerificationLimit = 256 << 10

var literalFrameVerifiers [4]literalFrameVerifier

type literalFrameVerifier struct {
	mu          sync.Mutex
	fingerprint frameFingerprint
	data        []byte
}

func (f frameFingerprint) matchesLiteralFrame(data []byte) bool {
	if len(data) > literalFrameVerificationLimit {
		return f.matches(data)
	}
	slot := &literalFrameVerifiers[f.payload[0]%uint64(len(literalFrameVerifiers))]
	return slot.matches(f, data)
}

func (v *literalFrameVerifier) matches(f frameFingerprint, data []byte) bool {
	// A competing reader can verify its own frame without waiting for a slot.
	if !v.mu.TryLock() {
		return f.matches(data)
	}
	defer v.mu.Unlock()
	if v.fingerprint == f && v.data != nil {
		return bytes.Equal(v.data, data)
	}
	if !f.matches(data) {
		return false
	}
	if v.data == nil {
		v.data = make([]byte, 0, literalFrameVerificationLimit)
	}
	v.data = append(v.data[:0], data...)
	v.fingerprint = f
	return true
}

var errLiteralFrameEnd = errors.New("WAL literal frame reached end of window")

func (r *frameRowReader) scanLiteral(ctx context.Context, frame *Frame, start, end time.Time, work *store.QueryWork, visit func(uint64, store.Row) error) error {
	size := int(frame.End - frame.Start)
	// Try a small suffix for large, ordered frames when the lower bound
	// is near the end. Time proximity only predicts whether the probe
	// will pay off. The decoded rows establish whether it covers the range.
	// The caller has already charged the full frame's bytes and row count.
	suffix := frame.Ordered && size >= 64<<10 && frame.NextOrdinal-frame.FirstOrdinal > 2*literalSuffixRows &&
		frame.MinTime.Before(start) && frame.MaxTime.Sub(start) <= frame.MaxTime.Sub(frame.MinTime)/8 &&
		work.CanCharge(literalSuffixWork)
	stopAtEnd := frame.Ordered && !frame.MaxTime.Before(end)
	var seek literalFrameSeek
	if frame.search != nil && frame.Ordered && (frame.MinTime.Before(start) || stopAtEnd) {
		seek = frame.search.seek
	}
	seekWork := uint64(2 * bits.Len(uint(len(seek.points))))
	useSeek := len(seek.points) != 0 && work.CanCharge(seekWork)
	if !suffix && !stopAtEnd && !useSeek {
		return r.scan(frame, visit)
	}

	// Bind the entire read to the captured frame before using its order
	// and ordinal count to omit the prefix.
	if cap(r.verified) < size {
		store.PutBatchBuffer(r.verified)
		r.verified = store.TakeBatchBuffer(size)
	}
	data := r.verified[:size]
	region := trace.StartRegion(ctx, "query.wal-verify")
	err := frame.readChecked(r.input, data, frame.fingerprint.matchesLiteralFrame)
	region.End()
	if err != nil {
		return err
	}
	payload := data[frameHeader:]
	next := frame.FirstOrdinal
	if useSeek {
		if err := work.Charge(seekWork); err != nil {
			return err
		}
		// The fingerprint covers even the skipped bytes. The directory
		// points only to validated records, so blank NDJSON lines cannot
		// shift ordinals. Start before the first tie at the lower bound.
		lo := sort.Search(len(seek.points), func(i int) bool { return !seek.points[i].time.Before(start) })
		hi := lo + sort.Search(len(seek.points)-lo, func(i int) bool {
			return !seek.points[lo+i].time.Before(end)
		})
		if hi < len(seek.points) {
			payload = payload[:seek.points[hi].offset]
		}
		if lo != 0 {
			payload = payload[seek.points[lo-1].offset:]
			next += uint64(lo * seek.stride)
		}
	} else if suffix {
		covered, err := scanLiteralSuffix(ctx, frame, payload, start, visit)
		if covered || err != nil {
			return err
		}
		// A dense tie or long record may extend beyond the probe.
		defer trace.StartRegion(ctx, "query.wal-suffix-fallback").End()
		if err := work.Charge(literalSuffixWork); err != nil {
			return err
		}
	}
	// A verified monotone frame can stop at its first excluded timestamp,
	// including for a window at the minimum where the suffix cannot help.
	defer trace.StartRegion(ctx, "query.wal-literal-decode").End()
	err = store.VisitDecoded(payload, func(row store.Row) error {
		if stopAtEnd && !row.TS.Before(end) {
			return errLiteralFrameEnd
		}
		err := visit(next, row)
		next++
		return err
	})
	if err == errLiteralFrameEnd {
		return ctx.Err()
	}
	return err
}

func scanLiteralSuffix(ctx context.Context, frame *Frame, payload []byte, start time.Time, visit func(uint64, store.Row) error) (bool, error) {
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
		if err := ctx.Err(); err != nil {
			return false, err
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
			return false, err
		}
		end = line - 1
		if !found {
			continue // Blank physical lines have no ordinal.
		}
		if row.TS.Before(start) {
			// A strictly earlier row proves coverage, including when
			// the requested timestamp ties with several other rows.
			for i := count - 1; i >= 0; i-- {
				if err := visit(frame.NextOrdinal-1-uint64(i), rows[i]); err != nil {
					return true, err
				}
			}
			return true, nil
		}
		rows[count] = row
		count++
	}

	return false, nil
}
