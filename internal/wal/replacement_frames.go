package wal

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sort"

	"bog/internal/ingest"
)

// reuseSuffix verifies that the staged tail contains the exact payloads that
// produced the owner's published metadata. Logical offsets and ordinals stay
// fixed across replacement. Only the posting spool's byte offsets change.
func reuseSuffix(ctx context.Context, input io.ReaderAt, a Authority, source *captureLease,
	search *frameSearch, events *eventTailWriter, buffer []byte,
) ([]Frame, error) {
	first := sort.Search(len(source.frames), func(i int) bool { return source.frames[i].End > a.CoveredOffset })
	frames := append([]Frame(nil), source.frames[first:]...)
	ordinal, checked := a.NextOrdinal, 0
	err := walkFramePayloads(ctx, input, a.CoveredOffset, a.CommittedEnd, func(i int, start, end int64, payload []byte) error {
		if i >= len(frames) {
			return errors.New("copied WAL suffix has an unexpected frame")
		}
		f := frames[i]
		if f.Start != start || f.End != end || f.FirstOrdinal != ordinal || f.payloadDigest != sha256.Sum256(payload) {
			return fmt.Errorf("copied WAL frame differs from committed frame at %d", start)
		}
		ordinal, checked = f.NextOrdinal, i+1
		search.retain(f.search)
		search.retainRequest(f.requests)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if checked != len(frames) || ordinal != a.CommittedOrdinal {
		return nil, errors.New("copied WAL suffix ordinal mismatch")
	}
	if events != nil {
		if err := copySuffixPostings(ctx, frames, source.events, events, buffer); err != nil {
			return nil, err
		}
	}
	return frames, nil
}

func copySuffixPostings(ctx context.Context, frames []Frame, source *eventTail, events *eventTailWriter, buffer []byte) error {
	var start, end int64
	for i := range frames {
		f := &frames[i]
		if f.eventCount == 0 {
			continue
		}
		if end == start {
			start, end = f.eventBase, f.eventBase
		}
		if f.eventBase != end {
			return errors.New("committed suffix postings are discontinuous")
		}
		f.eventBase -= start
		end += int64(f.eventCount) * ingest.PostingSize
	}
	if end == start {
		return nil
	}
	if source == nil || end != source.end {
		return errors.New("committed suffix postings do not reach the spool boundary")
	}
	dst := &eventTailOffset{file: events.tail.file}
	for pos := start; pos < end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := min(end-pos, 1<<20)
		written, err := io.CopyBuffer(dst, io.NewSectionReader(source.file, pos, size), buffer)
		if err != nil {
			return fmt.Errorf("copy WAL suffix postings: %w", err)
		}
		if written != size {
			return io.ErrUnexpectedEOF
		}
		pos += size
	}
	events.next = dst.next
	return nil
}
