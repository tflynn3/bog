package history

import (
	"context"
	"errors"
	"sort"

	"bog/internal/checkpoint"
)

// LiveOrdinalEnd caps a replay window at the checkpoint boundary and at the
// end of the sealed archive block containing from. Archive blocks cover
// consecutive ordinals even when their physical rows are in timestamp order.
// It also reports whether the window uses a remote run in this capture.
func (r *Reader) LiveOrdinalEnd(from, through uint64) (end uint64, remote bool, err error) {
	err = r.withScanGeneration(func(g *generation) error {
		end = min(through, g.info.Boundary.NextOrdinal)
		if from >= end {
			return errors.New("live replay checkpoint has no coverage")
		}
		archive := g.segments[len(g.segments)-int(g.info.ArchiveCount):]
		i := liveArchiveIndex(archive, from)
		if i < len(archive) {
			s := &archive[i]
			if from < s.archiveFirst {
				end = min(end, s.archiveFirst)
			} else {
				end = min(end, s.archiveFirst+uint64(s.archiveRows))
				remote = s.remote != nil
			}
		}
		return nil
	})
	return end, remote, err
}

// liveOrdinalSegments skips unrelated archive blocks using their ordinal ranges.
func (g *generation) liveOrdinalSegments(from, through uint64) []segment {
	archive := g.segments[len(g.segments)-int(g.info.ArchiveCount):]
	if len(archive) == 0 || from < archive[0].archiveFirst {
		return g.segments
	}
	first := liveArchiveIndex(archive, from)
	end := sort.Search(len(archive), func(i int) bool { return archive[i].archiveFirst >= through })
	return archive[first:end]
}

func liveArchiveIndex(archive []segment, from uint64) int {
	return sort.Search(len(archive), func(i int) bool {
		return archive[i].archiveFirst+uint64(archive[i].archiveRows) > from
	})
}

// ScanRemoteLiveOrdinals scans a window within one offloaded run. The caller
// obtains the window and placement with LiveOrdinalEnd on the same reader.
//
// The visitor reports when the required append-order prefix is complete.
func (r *Reader) ScanRemoteLiveOrdinals(ctx context.Context, from, through uint64, options WatchScanOptions,
	visit func(checkpoint.BlockRow) (bool, error),
) error {
	return r.withScanGeneration(func(g *generation) error {
		archive := g.liveOrdinalSegments(from, through)
		if len(archive) != 1 || archive[0].remote == nil {
			return errors.New("remote live replay requires a single offloaded run")
		}
		s := &archive[0]
		if from < s.archiveFirst || from >= through || through > s.archiveFirst+uint64(s.archiveRows) {
			return errors.New("invalid remote live replay window")
		}
		scratch := options.Scratch
		if scratch == nil {
			scratch = &WatchScanScratch{}
		}
		if scratch.block == nil {
			block := checkpoint.NewIndexedBlockScratch(nil)
			scratch.block = &block
		}
		cache := archiveReadCache{ctx: ctx}
		cursor := s.block.Cursor(archiveReaderAt{s.remote, &cache}, s.block.Start())
		for !cursor.AtEnd() {
			if err := ctx.Err(); err != nil {
				return err
			}
			row, err := cursor.Next(scratch.block)
			if err != nil {
				return segmentError(s.name, err)
			}
			if options.LiveStats != nil {
				options.LiveStats.DecodedBytes += uint64(row.LineBytes)
			}
			if row.Ordinal < from || row.Ordinal >= through {
				continue
			}
			if options.Select != nil {
				selected, err := options.Select(&cursor, row)
				if err != nil {
					return err
				}
				if !selected {
					continue
				}
			}
			raw, err := watchReadLine(&cursor, row, &scratch.line, nil)
			if err != nil {
				return segmentError(s.name, err)
			}
			if options.LiveStats != nil {
				options.LiveStats.CopiedBytes += uint64(row.LineBytes)
			}
			if options.LineRead != nil {
				options.LineRead()
			}
			done, err := visit(raw)
			if err != nil {
				return err
			}
			if done {
				break
			}
		}
		return ctx.Err()
	})
}

// LiveScanStats observes line bytes described by decoded records and copied
// out of the checkpoint. It is scoped to one synchronous scan.
type LiveScanStats struct {
	DecodedBytes, CopiedBytes uint64
}
