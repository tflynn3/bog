package wal

import (
	"context"
	"errors"
	"io"
	"os"

	"bog/internal/ingest"
)

// EventIndexBuild stages replacement postings for a single WAL inode. The
// caller holds off tail replacement and feeds it successively newer captures.
type EventIndexBuild struct {
	identity FileIdentity
	frames   []Frame
	end      int64
	ordinal  uint64
	bounds   frameBounds
	writer   eventTailWriter
	payload  []byte
}

func NewEventIndexBuild(root *os.Root, dir *os.File, cut *Capture, projector *ingest.EventProjector) (*EventIndexBuild, error) {
	tail, err := openEventTail(dir, root)
	if err != nil {
		return nil, err
	}
	b := &EventIndexBuild{
		identity: cut.Identity(),
		end:      cut.CommittedEnd(), ordinal: cut.NextOrdinal(),
		writer: eventTailWriter{tail: tail, projector: projector},
	}
	if len(cut.lease.frames) != 0 {
		first := cut.lease.frames[0]
		b.end, b.ordinal = first.Start, first.FirstOrdinal
	}
	return b, nil
}

// CatchUp reads whole committed frames. When bounded is true it returns
// false without doing work if the delta is too large for the append fence.
func (b *EventIndexBuild) CatchUp(ctx context.Context, cut *Capture, bounded bool) (bool, error) {
	frames := cut.lease.frames
	n := len(b.frames)
	if cut.Identity() != b.identity || len(frames) < n || cut.CommittedEnd() < b.end || cut.NextOrdinal() < b.ordinal {
		return false, errors.New("WAL event build lost its committed prefix")
	}
	if bounded && (len(frames)-n > 4 || cut.CommittedEnd()-b.end > 256<<10) {
		return false, nil
	}
	b.writer.ctx = ctx
	var header [frameHeader]byte
	for _, frame := range frames[n:] {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if frame.Start != b.end || frame.FirstOrdinal != b.ordinal {
			return false, errors.New("WAL event build encountered a discontinuous frame")
		}
		if err := readFrame(io.NewSectionReader(cut, frame.Start, frame.End-frame.Start), frame.Start, frame.End, &header, &b.payload); err != nil {
			return false, err
		}
		frame.eventBase, frame.eventCount, frame.eventRowBytes = 0, 0, 0
		frame.eventIPs = eventIPSummary{}
		if err := b.writer.index(&frame, b.payload, nil); err != nil {
			return false, err
		}
		if frame.eventCount != 0 {
			b.bounds.eventFrames++
			b.bounds.eventRowBytes = max(b.bounds.eventRowBytes, frame.eventRowBytes)
		}
		b.frames = append(b.frames, frame)
		b.end, b.ordinal = frame.End, frame.NextOrdinal
	}
	if b.end != cut.CommittedEnd() || b.ordinal != cut.NextOrdinal() {
		return false, errors.New("WAL event build did not reach the captured commit boundary")
	}
	return true, nil
}

// InstallEventIndex transfers a complete build under the WAL I/O fence. The
// caller has reconciled it to the current capture and excluded checkpoint
// replacement. The returned function releases the old spool owner reference.
func (r *Replacement) InstallEventIndex(b *EventIndexBuild) func() error {
	l := r.l
	l.mu.Lock()
	old := l.captures.events
	b.writer.tail.end = b.writer.next
	l.frames, l.captures.events, l.projector = b.frames, b.writer.tail, b.writer.projector
	l.bounds.eventFrames, l.bounds.eventRowBytes = b.bounds.eventFrames, b.bounds.eventRowBytes
	b.writer.tail = nil
	l.mu.Unlock()
	return old.close
}

// Close discards unselected postings. It is safe after installation.
func (b *EventIndexBuild) Close() error {
	tail := b.writer.tail
	b.writer.tail = nil
	return tail.close()
}
