package store

import (
	"container/heap"
	"sort"
	"strings"
	"time"
)

const blockSize = 128
const blockBudget = 64 << 10

type blockFilter = ByteGramFilter

func buildBlock(rows []Row) *blockFilter {
	size := 0
	for _, row := range rows {
		if len(row.Line) > blockBudget-size {
			return nil
		}
		size += len(row.Line)
	}
	b := new(blockFilter)
	for _, row := range rows {
		b.AddLine([]byte(row.Line))
	}
	return b
}

func literalProbes(literal string) []uint64 {
	return AppendByteGramProbes(make([]uint64, 0, ByteGramProbeCount(literal)), literal)
}

func (b *ByteGramFilter) mayContainProbes(bits []uint64) bool {
	return b.MayContain(bits)
}

type latestHeap struct {
	rows     []Row
	ordinals []int
}

func (h latestHeap) Len() int           { return len(h.ordinals) }
func (h latestHeap) Less(i, j int) bool { return rowLess(h.rows, h.ordinals[j], h.ordinals[i]) }
func (h latestHeap) Swap(i, j int)      { h.ordinals[i], h.ordinals[j] = h.ordinals[j], h.ordinals[i] }
func (h *latestHeap) Push(x any)        { h.ordinals = append(h.ordinals, x.(int)) }
func (h *latestHeap) Pop() any {
	n := len(h.ordinals) - 1
	x := h.ordinals[n]
	h.ordinals = h.ordinals[:n]
	return x
}
func rowLess(rows []Row, a, b int) bool {
	if rows[a].TS.Equal(rows[b].TS) {
		return a < b
	}
	return rows[a].TS.Before(rows[b].TS)
}
func queryBlocks(rows []Row, blocks []int, count int, start, end time.Time, literal string, after *Position, matches *queryMatches, work *QueryWork) error {
	capacity := matches.limit
	if matches.lookahead && capacity < count {
		capacity++
	}
	if capacity > count {
		capacity = count
	}
	h := &latestHeap{rows: rows}
	defer func() { releaseQueryInts(matches.memory, cap(h.ordinals)) }()
	for _, first := range blocks {
		last := min(first+blockSize, count)
		for ordinal := first; ordinal < last; ordinal++ {
			row := rows[ordinal]
			eligible := !row.TS.Before(start) && row.TS.Before(end) &&
				after.precedes(row.TS, ordinal)
			if err := work.row(row.Line, eligible); err != nil {
				return err
			}
			if !eligible || !strings.Contains(row.Line, literal) {
				continue
			}
			if h.Len() < capacity {
				if err := growQueryInts(&h.ordinals, capacity, matches.memory); err != nil {
					return err
				}
				heap.Push(h, ordinal)
			} else if capacity > 0 && rowLess(rows, ordinal, h.ordinals[0]) {
				h.ordinals[0] = ordinal
				heap.Fix(h, 0)
			}
		}
	}
	sort.Slice(h.ordinals, func(i, j int) bool { return rowLess(rows, h.ordinals[i], h.ordinals[j]) })
	for _, ordinal := range h.ordinals {
		if done, err := matches.add(rows[ordinal], ordinal, len(h.ordinals)); done || err != nil {
			return err
		}
	}
	return nil
}
