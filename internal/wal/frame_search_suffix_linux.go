package wal

import (
	"bytes"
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

func (r *frameRowReader) scanLiteral(frame *Frame, start time.Time, work *store.QueryWork, visit func(uint64, store.Row) error) error {
	size := int(frame.End - frame.Start)
	// Try a small suffix for large, ordered frames when the lower bound
	// is near the end. Time proximity only predicts whether the probe
	// will pay off. The decoded rows establish whether it covers the range.
	// The caller has already charged the full frame's bytes and row count.
	if !frame.Ordered || size < 64<<10 || frame.NextOrdinal-frame.FirstOrdinal <= 2*literalSuffixRows ||
		!frame.MinTime.Before(start) || frame.MaxTime.Sub(start) > frame.MaxTime.Sub(frame.MinTime)/8 ||
		!work.CanCharge(literalSuffixWork) {
		return r.scan(frame, visit)
	}

	// Bind the entire read to the captured frame before using its order
	// and ordinal count to omit the prefix.
	data := store.TakeBatchBuffer(size)
	defer store.PutBatchBuffer(data)
	if err := frame.readChecked(r.input, data, frame.fingerprint.matchesLiteralFrame); err != nil {
		return err
	}
	payload := data[frameHeader:]
	var storage [literalSuffixRows]store.Row
	rows := storage[:0]
	err := store.VisitDecodedRecords(literalFrameSuffix(payload), func(row store.Row, _ int, _ []byte) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		return err
	}
	if len(rows) != 0 && rows[0].TS.Before(start) {
		// The first decoded row is strictly below the lower bound, so
		// no omitted row qualifies. Count decoded rows to recover the
		// original ordinals even when the payload contains blank lines.
		first := frame.NextOrdinal - uint64(len(rows))
		for i, row := range rows {
			if err := visit(first+uint64(i), row); err != nil {
				return err
			}
		}
		return nil
	}

	// A dense cluster can begin before the probe, including a tie at
	// start. Reuse the verified bytes and charge for the additional work.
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

// literalFrameSuffix returns at most literalSuffixRows complete physical
// records from the last literalSuffixBytes bytes of the payload.
func literalFrameSuffix(payload []byte) []byte {
	lo, end := max(0, len(payload)-literalSuffixBytes), len(payload)
	if end > 0 && payload[end-1] == '\n' {
		end--
	}
	start := len(payload)
	for range literalSuffixRows {
		i := bytes.LastIndexByte(payload[lo:end], '\n')
		if i < 0 {
			if lo == 0 {
				return payload
			}
			break
		}
		end = lo + i
		start = end + 1
	}
	return payload[start:]
}
