package main

import (
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"runtime/trace"
	"strconv"
	"strings"
	"time"

	"bog/internal/checkpoint"
	"bog/internal/history"
	"bog/internal/httpapi"
	"bog/internal/ingest"
	"bog/internal/store"
	"bog/internal/wal"
)

const pageLineBytes = 4 << 20
const aggregateScanBytes = 72 << 20

// A frame reservation includes the encoded payload, JSON decoder scratch,
// and temporary line copies. The remaining charge covers history seek pages,
// the small archive page decoder, the retained literal cache fill, both merge
// prefixes (including a row considered for lookahead), and positions.
func scanBound(limit, frame, line int) uint64 {
	// Reserve the uint64 probe positions for the WAL and history scans.
	const probeBytes = 8 * (2*store.MaxRetainedByteGramProbes + store.MaxLongByteGramProbes)
	frame = 1 << bits.Len(uint(max(64<<10, frame)-1))
	line = 1 << bits.Len(uint(max(256, line)-1))
	lines := min(uint64(pageLineBytes), uint64(limit)*uint64(line))
	return (5 << 20) + probeBytes + uint64(frame)*8 + lines*4 + uint64(line)*3 + uint64(limit)*256
}

type retainedView struct {
	recoveryView
	tail      *wal.Capture
	reader    *history.Reader
	projector *ingest.EventProjector
	refs      int
	released  bool
	id        string
	original  *retainedView
	offset    uint64         // Original member's frozen ordinal boundary.
	wire      wal.WholeFrame // Borrowed by an ordinary response through capture release.
}

func (v *retainedView) close() error {
	v.wire.Release()
	err := errors.Join(v.reader.Close(), v.tail.Release())
	if v.original != nil {
		err = errors.Join(err, v.original.close())
	}
	return err
}

// The caller holds s.mu across both pins, excluding activation. Release
// the WAL mutex as soon as the boundary and matching inode are captured so
// append publication can proceed during catalog admission.
func (s *retained) pinLocked(ctx context.Context) (*retainedView, error) {
	tail, authority, err := s.capturePageTail(ctx)
	if err != nil {
		return nil, err
	}
	return s.pinCapturedTailLocked(ctx, tail, authority)
}

func (s *retained) capturePageTail(ctx context.Context) (*wal.Capture, wal.Authority, error) {
	var tail *wal.Capture
	var authority wal.Authority
	walPin := trace.StartRegion(ctx, "query.wal-pin")
	err := s.wal.WithCapture(ctx, func(c *wal.Capture, a wal.Authority) error {
		tail, authority = c, a
		return nil
	})
	walPin.End()
	return tail, authority, err
}

// The caller holds s.mu and has checked that the tail belongs to the
// installed publication. This method consumes the tail pin.
func (s *retained) pinCapturedTailLocked(ctx context.Context, tail *wal.Capture, authority wal.Authority) (*retainedView, error) {
	point := checkpoint.RecoveryPoint{
		Generation: [32]byte(s.current.ID), CoveredOffset: s.current.Boundary.CoveredOffset,
		NextOrdinal: s.current.Boundary.NextOrdinal, CommittedEnd: tail.CommittedEnd(),
		CommittedOrdinal: tail.NextOrdinal(),
	}
	if authority.Version != 0 {
		selected, err := checkpointPoint(authority)
		point.SuffixSHA256 = selected.SuffixSHA256
		if err != nil || selected != point {
			return nil, errors.Join(errors.New("retained capture authority changed"), err, tail.Release())
		}
	}
	historyPin := trace.StartRegion(ctx, "query.history-pin")
	reader, err := s.catalog.AcquireCurrentUntil(ctx, time.Time{})
	historyPin.End()
	if err != nil {
		return nil, errors.Join(err, tail.Release())
	}
	return &retainedView{recoveryView: recoveryView{s: s, input: tail, point: point, name: s.manifest},
		tail: tail, reader: reader, projector: s.projector}, nil
}

// A raw page needs only the committed rows, so it can take the WAL pin
// without blocking other users of s.mu while append publication holds
// the WAL mutex. Pair the pins only if checkpoint selection stayed put.
func (s *retained) pinRawPage(ctx context.Context) (*retainedView, error) {
	tail, authority, err := s.capturePageTail(ctx)
	if err != nil {
		return nil, err
	}
	return s.pinRawPageTail(ctx, tail, authority)
}

func (s *retained) pinRawPageTail(ctx context.Context, tail *wal.Capture, authority wal.Authority) (*retainedView, error) {
	wait := trace.StartRegion(ctx, "query.pin-lock-wait")
	s.mu.Lock()
	wait.End()
	if authority.Sequence == s.ordinal {
		v, err := s.pinCapturedTailLocked(ctx, tail, authority)
		s.mu.Unlock()
		return v, err
	}
	s.mu.Unlock()

	// A checkpoint replaced this tail before the catalog pin. Drop it
	// and take both pins under s.mu once, even if selection is busy.
	defer trace.StartRegion(ctx, "query.repin-after-selection").End()
	err := tail.Release()
	s.signalPinRelease()
	if err != nil {
		return nil, err
	}
	return s.pin(ctx)
}

func (s *retained) PageScanBytes(req httpapi.PageRequest) uint64 {
	if req.Limit < 1 || req.Limit > 1000 {
		return aggregateScanBytes
	}
	ctx := context.Background()
	start, end := req.Filter.Start, req.Filter.End
	var frame, line int
	if req.Capture == "" {
		// WAL planning takes its own metadata snapshot. Keep its lock
		// wait and frame traversal out of the retained critical section.
		walBound := trace.StartRegion(ctx, "query.preflight-wal-bound")
		frame, line = s.wal.QueryScanBounds(start, end)
		walBound.End()
	}
	wait := trace.StartRegion(ctx, "query.preflight-lock-wait")
	s.mu.Lock()
	wait.End()
	if req.Capture != "" {
		defer s.mu.Unlock()
		if v := s.views[req.Capture]; v != nil {
			return v.pageScanBound(req)
		}
		return scanBound(req.Limit, 0, 0)
	}
	historyBound := trace.StartRegion(ctx, "query.preflight-history-bound")
	// A checkpoint between the WAL and history samples can count covered
	// data twice. Page rechecks the pinned view before allocating.
	line = max(line, s.current.MaxLineBytes)
	restarts := s.catalog.ScanRestartBytes(start, end)
	s.mu.Unlock()
	historyBound.End()
	return scanBound(req.Limit, frame, line) + restarts
}

func (v *retainedView) scanBound(limit int) uint64 {
	n := v.localScanBound(limit) + v.reader.Generation().RestartBytes
	if v.original != nil {
		original := v.original.localScanBound(limit) + v.original.reader.Generation().RestartBytes
		return pairedPageScanBytes(limit, n, original)
	}
	return n
}

func (v *retainedView) pageScanBound(req httpapi.PageRequest) uint64 {
	start, end := req.Filter.Start, req.Filter.End
	frame, line := v.tail.QueryScanBounds(start, end)
	n := scanBound(req.Limit, frame, max(line, v.reader.Generation().MaxLineBytes)) + v.reader.ScanRestartBytes(start, end)
	if v.original != nil {
		original := v.original.pageScanBound(req)
		return pairedPageScanBytes(req.Limit, n, original)
	}
	return n
}

func (v *retainedView) localScanBound(limit int) uint64 {
	frame, line := v.tail.ScanBounds()
	g := v.reader.Generation()
	return scanBound(limit, frame, max(line, g.MaxLineBytes))
}

func (s *retained) donePage(v *retainedView) error {
	s.mu.Lock()
	v.refs--
	closeView := v.released && v.refs == 0
	if closeView {
		delete(s.views, v.id)
	}
	s.mu.Unlock()
	if closeView {
		err := v.close()
		s.signalPinRelease()
		return err
	}
	return nil
}

func (s *retained) Release(id string) error {
	s.mu.Lock()
	v := s.views[id]
	if v == nil || v.released {
		s.mu.Unlock()
		return nil
	}
	v.released = true
	closeView := v.refs == 0
	if closeView {
		delete(s.views, v.id)
	}
	s.mu.Unlock()
	if closeView {
		err := v.close()
		s.signalPinRelease()
		return err
	}
	return nil
}

func parsePagePosition(raw httpapi.PagePosition) (*history.Position, error) {
	if raw == "" {
		return nil, nil
	}
	stamp, ordinal, ok := strings.Cut(string(raw), "/")
	t, timeErr := time.Parse(time.RFC3339Nano, stamp)
	n, ordinalErr := strconv.ParseUint(ordinal, 10, 64)
	if !ok || timeErr != nil || ordinalErr != nil {
		return nil, store.ErrInvalidQueryCursor
	}
	return &history.Position{Time: t, Ordinal: n}, nil
}

const pagePositionBytes = 52 // RFC3339Nano in UTC, slash, and uint64 decimal.

func appendPagePosition(dst []byte, t time.Time, ordinal uint64) []byte {
	dst = t.AppendFormat(dst, time.RFC3339Nano)
	return strconv.AppendUint(append(dst, '/'), ordinal, 10)
}

func pagePosition(t time.Time, ordinal uint64) httpapi.PagePosition {
	var buf [pagePositionBytes]byte
	return httpapi.PagePosition(appendPagePosition(buf[:0], t, ordinal))
}

// Page positions share append-only buffers. Each string remains valid
// through encoding and delivery, including when a new buffer is started.
type pagePositions struct {
	text strings.Builder
}

func (p *pagePositions) add(t time.Time, ordinal uint64, remaining int) httpapi.PagePosition {
	if p.text.Cap()-p.text.Len() < pagePositionBytes {
		chunk := 128
		if p.text.Len() == 0 {
			chunk = 8 // Keep the first allocation small for sparse pages.
		}
		p.text.Reset()
		p.text.Grow(min(remaining, chunk) * pagePositionBytes)
	}
	var buf [pagePositionBytes]byte
	start := p.text.Len()
	p.text.Write(appendPagePosition(buf[:0], t, ordinal))
	return httpapi.PagePosition(p.text.String()[start:])
}

func compareRows(a, b checkpoint.BlockRow) int {
	return cmp.Or(a.Row.TS.Compare(b.Row.TS), cmp.Compare(a.Ordinal, b.Ordinal))
}

type tailPrefix struct {
	rows     []checkpoint.BlockRow
	bytes    int
	more     bool
	heap     bool
	excluded history.Position
}

func (t tailPrefix) Len() int           { return len(t.rows) }
func (t tailPrefix) Less(i, j int) bool { return compareRows(t.rows[i], t.rows[j]) > 0 }
func (t tailPrefix) Swap(i, j int)      { t.rows[i], t.rows[j] = t.rows[j], t.rows[i] }
func (t *tailPrefix) Push(row any)      { t.rows = append(t.rows, row.(checkpoint.BlockRow)) }
func (t *tailPrefix) Pop() any {
	last := len(t.rows) - 1
	row := t.rows[last]
	t.rows[last] = checkpoint.BlockRow{}
	t.rows = t.rows[:last]
	return row
}

func (t *tailPrefix) omit(row checkpoint.BlockRow) {
	ordered := row.Row.TS.Compare(t.excluded.Time)
	if !t.more || ordered < 0 || ordered == 0 && row.Ordinal < t.excluded.Ordinal {
		t.excluded = history.Position{Time: row.Row.TS, Ordinal: row.Ordinal}
	}
	t.more = true
}

func (t *tailPrefix) add(row checkpoint.BlockRow, limit int) {
	t.addBounded(row, limit, pageLineBytes)
}

func (t *tailPrefix) addBounded(row checkpoint.BlockRow, limit, lineBytes int) {
	if !t.heap {
		// Most narrow ranges fit in the page. Only build the heap if
		// a row actually competes for space.
		if len(t.rows) < limit && (len(t.rows) == 0 || len(row.Row.Line) <= lineBytes-t.bytes) {
			t.rows = append(t.rows, row)
			t.bytes += len(row.Row.Line)
			return
		}
		t.ensureHeap()
	}
	if t.more {
		ordered := row.Row.TS.Compare(t.excluded.Time)
		if ordered > 0 || ordered == 0 && row.Ordinal >= t.excluded.Ordinal {
			return
		}
	}
	if len(t.rows) == limit && compareRows(t.rows[0], row) <= 0 {
		t.omit(row)
		return
	}
	heap.Push(t, row)
	t.bytes += len(row.Row.Line)
	for len(t.rows) > limit || len(t.rows) > 1 && t.bytes > lineBytes {
		last := heap.Pop(t).(checkpoint.BlockRow)
		t.bytes -= len(last.Row.Line)
		t.omit(last)
	}
}

func (t *tailPrefix) ensureHeap() {
	if !t.heap {
		heap.Init(t)
		t.heap = true
	}
}

// addOrdered appends the in-order prefix directly. The first omitted row is
// the lookahead the merge needs to know where to stop.
func (t *tailPrefix) addOrdered(row checkpoint.BlockRow, limit int) error {
	if len(t.rows) == limit || (len(t.rows) > 0 && len(row.Row.Line) > pageLineBytes-t.bytes) {
		t.omit(row)
		return io.EOF
	}
	t.rows = append(t.rows, row)
	t.bytes += len(row.Row.Line)
	return nil
}

func mergeLocalPage(limit int, lastPositionOnly bool, tail tailPrefix, work *store.QueryWork, scanHistory func(func(checkpoint.BlockRow) error) error) (httpapi.PageResult, error) {
	var result httpapi.PageResult
	var positions pagePositions
	var lastOrdinal uint64
	bytes, i := 0, 0
	add := func(row checkpoint.BlockRow) error {
		if len(result.Rows) == limit || len(result.Rows) > 0 && len(row.Row.Line) > pageLineBytes-bytes {
			return io.EOF // This known additional match proves More.
		}
		if err := work.Charge(1); err != nil {
			return err
		}
		var position httpapi.PagePosition
		if lastPositionOnly {
			lastOrdinal = row.Ordinal
		} else {
			position = positions.add(row.Row.TS, row.Ordinal, limit-len(result.Rows))
		}
		if len(result.Rows) == cap(result.Rows) {
			// Cap geometric growth at the requested limit. The old and new
			// backing arrays coexist during the copy and are covered by scanBound.
			capacity := min(limit, max(8, 2*cap(result.Rows)))
			rows := make([]httpapi.PageRow, len(result.Rows), capacity)
			copy(rows, result.Rows)
			result.Rows = rows
		}
		result.Rows = append(result.Rows, httpapi.PageRow{Row: row.Row, Position: position})
		bytes += len(row.Row.Line)
		return nil
	}
	err := scanHistory(func(row checkpoint.BlockRow) error {
		for i < len(tail.rows) && compareRows(tail.rows[i], row) < 0 {
			if err := add(tail.rows[i]); err != nil {
				return err
			}
			i++
		}
		if i == len(tail.rows) && tail.more {
			ordered := row.Row.TS.Compare(tail.excluded.Time)
			if ordered > 0 || ordered == 0 && row.Ordinal > tail.excluded.Ordinal {
				return io.EOF
			}
		}
		return add(row)
	})
	if err == nil {
		for ; i < len(tail.rows); i++ {
			if err = add(tail.rows[i]); err != nil {
				break
			}
		}
	}
	if err != nil && err != io.EOF {
		return httpapi.PageResult{}, fmt.Errorf("scan retained history: %w", err)
	}
	result.More = err == io.EOF || tail.more
	if lastPositionOnly && len(result.Rows) > 0 {
		last := &result.Rows[len(result.Rows)-1]
		last.Position = pagePosition(last.Row.TS, lastOrdinal)
	}
	return result, nil
}
