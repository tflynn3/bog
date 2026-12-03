package history

import (
	"errors"
	"sort"
)

// LiveOrdinalEnd caps a replay window at the checkpoint boundary and at the
// end of the sealed archive block containing from. Archive blocks cover
// consecutive ordinals even when their physical rows are in timestamp order.
func (r *Reader) LiveOrdinalEnd(from, through uint64) (uint64, error) {
	var end uint64
	err := r.withScanGeneration(func(g *generation) error {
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
			}
		}
		return nil
	})
	return end, err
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

// LiveScanStats observes line bytes described by decoded records and copied
// out of the checkpoint. It is scoped to one synchronous scan.
type LiveScanStats struct {
	DecodedBytes, CopiedBytes uint64
}
